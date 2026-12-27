use chunq::protocol::PartMetadata;
use chunq::receiver::{run_receiver, ReceiverConfig};
use chunq::sender::{run_sender, SenderConfig};
use chunq::transfer::{build_file_metadata, TransferEvent};
use tokio::sync::{mpsc, watch};

#[tokio::test]
async fn end_to_end_p2p_transfer_and_resume() {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_dir = tempfile::tempdir().unwrap();

    // Create a 1.5 MiB test file split into 256 KiB chunks (6 chunks).
    let chunk_size: u32 = 256 * 1024;
    let file_size = 6 * (chunk_size as usize);
    let data: Vec<u8> = (0..file_size).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    let src_path = src_dir.path().join("archive.bin");
    tokio::fs::write(&src_path, &data).await.unwrap();

    // Pre-seed a partial download with the first 3 chunks already verified
    // to verify automatic resume skips already-completed chunks.
    let meta = build_file_metadata(&src_path, chunk_size).await.unwrap();
    let part_path = dst_dir.path().join("archive.bin.chunq.part");
    let meta_path = dst_dir.path().join("archive.bin.chunq.meta");

    let mut partial = vec![0u8; file_size];
    let half = 3 * (chunk_size as usize);
    partial[..half].copy_from_slice(&data[..half]);
    tokio::fs::write(&part_path, &partial).await.unwrap();

    let mut part_state = PartMetadata::new(meta.clone());
    part_state.bitmap.set(0);
    part_state.bitmap.set(1);
    part_state.bitmap.set(2);
    part_state.save_atomic(&meta_path).await.unwrap();

    // Start sender node.
    let (send_ev_tx, mut send_ev_rx) = mpsc::unbounded_channel();
    let (_cancel_tx, cancel_rx) = watch::channel(false);

    let sender_cfg = SenderConfig {
        file_path: src_path.clone(),
        chunk_size,
        rate_limit_bytes_per_sec: None,
    };
    let sender_handle = tokio::spawn(run_sender(sender_cfg, send_ev_tx, cancel_rx.clone()));

    // Wait for Ready event containing the 6-digit pair code and shareable ticket.
    let ticket = loop {
        match send_ev_rx.recv().await {
            Some(TransferEvent::Ready {
                pair_code, ticket, ..
            }) => {
                assert_eq!(pair_code.len(), 7);
                break ticket;
            }
            Some(_) => continue,
            None => panic!("sender exited before emitting Ready event"),
        }
    };

    // Start receiver node pointing to dst_dir with the partial state.
    let (recv_ev_tx, mut recv_ev_rx) = mpsc::unbounded_channel();
    let receiver_cfg = ReceiverConfig {
        ticket,
        output_dir: dst_dir.path().to_path_buf(),
        rate_limit_bytes_per_sec: None,
    };

    let received_path = run_receiver(receiver_cfg, recv_ev_tx, cancel_rx)
        .await
        .expect("receiver transfer failed")
        .expect("expected output path");

    sender_handle.await.unwrap().expect("sender transfer failed");

    // Verify receiver saw a Resume event and only transferred the remaining 3 chunks.
    let mut saw_resume = false;
    let mut transferred_this_session = None;
    while let Ok(ev) = recv_ev_rx.try_recv() {
        match ev {
            TransferEvent::Resuming {
                completed_chunks, ..
            } => {
                assert_eq!(completed_chunks, 3);
                saw_resume = true;
            }
            TransferEvent::Completed {
                transferred_this_session: bytes,
                ..
            } => {
                transferred_this_session = Some(bytes);
            }
            _ => {}
        }
    }
    assert!(saw_resume, "receiver should have resumed from partial state");
    assert_eq!(
        transferred_this_session,
        Some((file_size - half) as u64),
        "only the missing 3 chunks should have been transferred"
    );

    // Verify final file contents are byte-for-byte identical and sidecars are cleaned up.
    assert_eq!(received_path, dst_dir.path().join("archive.bin"));
    assert!(!part_path.exists(), ".chunq.part should be renamed away");
    assert!(!meta_path.exists(), ".chunq.meta should be removed");
    let final_bytes = tokio::fs::read(&received_path).await.unwrap();
    assert_eq!(final_bytes, data);
}
