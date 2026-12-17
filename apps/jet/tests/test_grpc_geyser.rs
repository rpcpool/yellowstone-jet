use {
    futures::{Stream, StreamExt, stream},
    solana_clock::Slot,
    solana_hash::Hash,
    std::time::Duration,
    tokio::sync::broadcast,
    tokio_util::sync::CancellationToken,
    yellowstone_grpc_proto::{
        prelude::{
            BlockHeight, SubscribeUpdate, SubscribeUpdateBlockMeta, SubscribeUpdatePing,
            SubscribeUpdateSlot, subscribe_update::UpdateOneof,
        },
        tonic::Status,
    },
    yellowstone_jet::{
        grpc_geyser::{GeyserError, GeyserSubscriber},
        util::{CommitmentLevel, SlotStatus},
    },
};

const SLOT_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

/*
 * Test helpers to create gRPC messages
 */
const fn create_slot_update(slot: Slot, status: i32) -> SubscribeUpdate {
    SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot,
            status,
            parent: None,
            dead_error: None,
            bank_id: None,
        })),
        filters: vec![],
        created_at: None,
    }
}

fn create_block_meta(slot: Slot, block_height: Option<u64>) -> SubscribeUpdate {
    SubscribeUpdate {
        update_oneof: Some(UpdateOneof::BlockMeta(SubscribeUpdateBlockMeta {
            slot,
            blockhash: Hash::new_unique().to_string(),
            rewards: None,
            block_time: None,
            block_height: block_height.map(|h| BlockHeight { block_height: h }),
            parent_blockhash: Default::default(),
            parent_slot: 0,
            executed_transaction_count: 0,
            entries_count: 0,
            bank_id: 0,
        })),
        filters: vec![],
        created_at: None,
    }
}

const fn create_ping() -> SubscribeUpdate {
    SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Ping(SubscribeUpdatePing {})),
        filters: vec![],
        created_at: None,
    }
}

/// Yields each message after its delay.
fn timed_stream(
    items: Vec<(Duration, SubscribeUpdate)>,
) -> impl Stream<Item = Result<SubscribeUpdate, Status>> + Unpin {
    stream::iter(items)
        .then(|(delay, msg)| async move {
            tokio::time::sleep(delay).await;
            Ok(msg)
        })
        .boxed()
}

#[tokio::test]
async fn test_block_meta_before_slot_update() {
    let (slots_tx, mut slots_rx) = broadcast::channel(100);
    let (block_meta_tx, mut block_meta_rx) = broadcast::channel(100);

    // Block meta arrives before slot update
    let messages = vec![
        Ok(create_block_meta(100, Some(1000))),
        Ok(create_slot_update(100, SlotStatus::SlotConfirmed as i32)),
    ];
    let stream = stream::iter(messages);
    let cancellation_token = CancellationToken::new();
    let _ = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        cancellation_token.clone(),
    )
    .await;

    // Verify slot update
    let slot_update = slots_rx.recv().await.unwrap();
    assert_eq!(slot_update.slot, 100);
    assert_eq!(slot_update.slot_status, SlotStatus::SlotConfirmed);

    // Verify block meta was emitted when slot update arrived
    let block_meta = block_meta_rx.recv().await.unwrap();
    assert_eq!(block_meta.slot, 100);
    assert_eq!(block_meta.block_height, 1000);
    assert_eq!(block_meta.commitment, CommitmentLevel::Confirmed);
}

#[tokio::test]
async fn test_non_commitment_status_no_block_meta() {
    let (slots_tx, mut slots_rx) = broadcast::channel(100);
    let (block_meta_tx, mut block_meta_rx) = broadcast::channel(100);

    // Non-commitment statuses should not emit block meta
    let messages = vec![
        Ok(create_slot_update(
            100,
            SlotStatus::SlotFirstShredReceived as i32,
        )),
        Ok(create_block_meta(100, Some(1000))),
        Ok(create_slot_update(100, SlotStatus::SlotCompleted as i32)),
        Ok(create_slot_update(100, SlotStatus::SlotCreatedBank as i32)),
        Ok(create_slot_update(100, SlotStatus::SlotDead as i32)),
    ];
    let stream = stream::iter(messages);

    let cancellation_token = CancellationToken::new();
    let _ = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        cancellation_token.clone(),
    )
    .await;

    // Verify we got all the slot updates
    assert_eq!(
        slots_rx.recv().await.unwrap().slot_status,
        SlotStatus::SlotFirstShredReceived
    );
    assert_eq!(
        slots_rx.recv().await.unwrap().slot_status,
        SlotStatus::SlotCompleted
    );
    assert_eq!(
        slots_rx.recv().await.unwrap().slot_status,
        SlotStatus::SlotCreatedBank
    );
    assert_eq!(
        slots_rx.recv().await.unwrap().slot_status,
        SlotStatus::SlotDead
    );

    // Verify NO block meta was sent
    assert!(block_meta_rx.try_recv().is_err());
}

#[tokio::test]
async fn test_multiple_commitment_statuses() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, mut block_meta_rx) = broadcast::channel(100);

    // All commitment statuses should emit block meta
    let messages = vec![
        Ok(create_block_meta(100, Some(1000))),
        Ok(create_slot_update(100, SlotStatus::SlotProcessed as i32)),
        Ok(create_slot_update(100, SlotStatus::SlotConfirmed as i32)),
        Ok(create_slot_update(100, SlotStatus::SlotFinalized as i32)),
    ];
    let stream = stream::iter(messages);

    let cancellation_token = CancellationToken::new();
    let _ = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        cancellation_token.clone(),
    )
    .await;

    // Verify we get block meta for each commitment level
    let meta1 = block_meta_rx.recv().await.unwrap();
    assert_eq!(meta1.commitment, CommitmentLevel::Processed);
    assert_eq!(meta1.slot, 100);
    assert_eq!(meta1.block_height, 1000);

    let meta2 = block_meta_rx.recv().await.unwrap();
    assert_eq!(meta2.commitment, CommitmentLevel::Confirmed);
    assert_eq!(meta2.slot, 100);

    let meta3 = block_meta_rx.recv().await.unwrap();
    assert_eq!(meta3.commitment, CommitmentLevel::Finalized);
    assert_eq!(meta3.slot, 100);
}

#[tokio::test]
async fn test_slot_tracking_cleanup_on_finalized() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, mut block_meta_rx) = broadcast::channel(100);

    /*
     * Test that slots before finalized are cleaned up from tracking
     */
    let messages = vec![
        // Add some slots with block meta
        Ok(create_block_meta(95, Some(995))),
        Ok(create_slot_update(95, SlotStatus::SlotProcessed as i32)),
        Ok(create_block_meta(96, Some(996))),
        Ok(create_slot_update(96, SlotStatus::SlotProcessed as i32)),
        Ok(create_block_meta(97, Some(997))),
        Ok(create_slot_update(97, SlotStatus::SlotProcessed as i32)),
        Ok(create_block_meta(98, Some(998))),
        Ok(create_slot_update(98, SlotStatus::SlotProcessed as i32)),
        Ok(create_block_meta(99, Some(999))),
        Ok(create_slot_update(99, SlotStatus::SlotProcessed as i32)),
        Ok(create_block_meta(100, Some(1000))),
        Ok(create_slot_update(100, SlotStatus::SlotProcessed as i32)),
        // Finalize slot 98 - should clean up slots < 98
        Ok(create_slot_update(98, SlotStatus::SlotFinalized as i32)),
        // Now slot 99 should still work (it's >= 98)
        Ok(create_slot_update(99, SlotStatus::SlotConfirmed as i32)),
    ];
    let stream = stream::iter(messages);

    let cancellation_token = CancellationToken::new();
    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        cancellation_token.clone(),
    )
    .await;

    // Stream ends, so we expect an error
    assert!(result.is_err());

    // Count block metas - we should have received them
    let mut count = 0;
    while block_meta_rx.try_recv().is_ok() {
        count += 1;
    }

    // We should have:
    // - 6 for initial Processed statuses (slots 95-100)
    // - 1 for slot 98 Finalized
    // - 1 for slot 99 Confirmed
    assert_eq!(count, 8);
}

#[tokio::test]
async fn test_stream_error_handling() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    let messages = vec![
        Ok(create_slot_update(100, SlotStatus::SlotProcessed as i32)),
        Err(Status::unavailable("connection lost")),
    ];
    let stream = stream::iter(messages);
    let cancellation_token = CancellationToken::new();
    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        cancellation_token.clone(),
    )
    .await;

    // Should return StreamError
    assert!(result.is_err());
    match result.unwrap_err() {
        yellowstone_jet::grpc_geyser::GeyserError::StreamError(_) => {}
        e => panic!("Expected StreamError, got {e:?}"),
    }
}

#[tokio::test]
async fn test_invalid_block_meta() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    let invalid_meta = create_block_meta(100, None);

    let messages = vec![Ok(invalid_meta)];
    let stream = stream::iter(messages);
    let cancellation_token = CancellationToken::new();
    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        cancellation_token.clone(),
    )
    .await;

    // Should return MissingBlockHeight error
    assert!(result.is_err());
    match result.unwrap_err() {
        yellowstone_jet::grpc_geyser::GeyserError::MissingBlockHeight => {}
        e => panic!("Expected MissingBlockHeight, got {e:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn test_idle_stream_returns_error() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    // A stream that never yields models a peer that vanished without closing the connection.
    let stream = stream::pending::<Result<SubscribeUpdate, Status>>();

    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        CancellationToken::new(),
    )
    .await;

    match result.unwrap_err() {
        GeyserError::SlotIdle(timeout) => assert_eq!(timeout, SLOT_IDLE_TIMEOUT),
        e => panic!("Expected SlotIdle, got {e:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn test_pings_do_not_reset_slot_idle_timeout() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    // A live server that sends pings but no slots.
    let gap = SLOT_IDLE_TIMEOUT - Duration::from_secs(1);
    let stream = stream::iter(0..)
        .then(move |_| async move {
            tokio::time::sleep(gap).await;
            Ok(create_ping())
        })
        .boxed();

    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        CancellationToken::new(),
    )
    .await;

    match result.unwrap_err() {
        GeyserError::SlotIdle(timeout) => assert_eq!(timeout, SLOT_IDLE_TIMEOUT),
        e => panic!("Expected SlotIdle, got {e:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn test_processed_block_resets_idle_timeout() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    // Two processed blocks, each just inside the idle timeout, then the stream ends.
    // Block meta and the processed status can arrive in either order.
    let gap = SLOT_IDLE_TIMEOUT - Duration::from_secs(1);
    let stream = timed_stream(vec![
        (gap, create_block_meta(1, Some(1))),
        (
            Duration::ZERO,
            create_slot_update(1, SlotStatus::SlotProcessed as i32),
        ),
        (gap, create_slot_update(2, SlotStatus::SlotProcessed as i32)),
        (Duration::ZERO, create_block_meta(2, Some(2))),
    ]);

    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        CancellationToken::new(),
    )
    .await;

    match result.unwrap_err() {
        GeyserError::StreamEnded => {}
        e => panic!("Expected StreamEnded, got {e:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn test_shred_updates_do_not_reset_slot_idle_timeout() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    // Replay has stopped: shred updates still arrive for new slots, but no slot is processed.
    // The stream runs for 10s, so the watchdog must fire before it ends.
    let stream = stream::iter(1u64..=50)
        .then(|slot| async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let status = if slot % 2 == 0 {
                SlotStatus::SlotCompleted
            } else {
                SlotStatus::SlotFirstShredReceived
            };
            Ok(create_slot_update(slot, status as i32))
        })
        .boxed();

    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        CancellationToken::new(),
    )
    .await;

    match result.unwrap_err() {
        GeyserError::SlotIdle(timeout) => assert_eq!(timeout, SLOT_IDLE_TIMEOUT),
        e => panic!("Expected SlotIdle, got {e:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn test_processed_slot_without_block_meta_does_not_reset_slot_idle_timeout() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    // Processed slots arrive without block meta, so the blockhash queue does not advance.
    // The stream runs for 10s, so the watchdog must fire before it ends.
    let stream = stream::iter(1u64..=50)
        .then(|slot| async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(create_slot_update(slot, SlotStatus::SlotProcessed as i32))
        })
        .boxed();

    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        CancellationToken::new(),
    )
    .await;

    match result.unwrap_err() {
        GeyserError::SlotIdle(timeout) => assert_eq!(timeout, SLOT_IDLE_TIMEOUT),
        e => panic!("Expected SlotIdle, got {e:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn test_repeated_processed_slot_does_not_reset_slot_idle_timeout() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    // One processed block, then the same slot for 10s: the processed slot does not advance.
    let initial = stream::iter([
        Ok(create_block_meta(1, Some(1))),
        Ok(create_slot_update(1, SlotStatus::SlotProcessed as i32)),
    ]);
    let repeats = stream::iter(0..50).then(|_| async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(create_slot_update(1, SlotStatus::SlotProcessed as i32))
    });
    let stream = initial.chain(repeats).boxed();

    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        CancellationToken::new(),
    )
    .await;

    match result.unwrap_err() {
        GeyserError::SlotIdle(timeout) => assert_eq!(timeout, SLOT_IDLE_TIMEOUT),
        e => panic!("Expected SlotIdle, got {e:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn test_processed_blocks_below_highest_slot_reset_idle_timeout() {
    let (slots_tx, _) = broadcast::channel(100);
    let (block_meta_tx, _) = broadcast::channel(100);

    // After a fork switch, replay processes blocks for lower slots than the highest one seen.
    // Each block is new to the blockhash queue, so each one resets the watchdog.
    let gap = SLOT_IDLE_TIMEOUT - Duration::from_secs(1);
    let mut items = vec![
        (Duration::ZERO, create_block_meta(100, Some(100))),
        (
            Duration::ZERO,
            create_slot_update(100, SlotStatus::SlotProcessed as i32),
        ),
    ];
    for slot in 1..=3 {
        items.push((gap, create_block_meta(slot, Some(slot))));
        items.push((
            Duration::ZERO,
            create_slot_update(slot, SlotStatus::SlotProcessed as i32),
        ));
    }
    let stream = timed_stream(items);

    let result = GeyserSubscriber::process_grpc_stream(
        stream,
        &slots_tx,
        &block_meta_tx,
        SLOT_IDLE_TIMEOUT,
        CancellationToken::new(),
    )
    .await;

    match result.unwrap_err() {
        GeyserError::StreamEnded => {}
        e => panic!("Expected StreamEnded, got {e:?}"),
    }
}
