mod module_bindings;

use module_bindings::*;
use spacetimedb_sdk::DbContext;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const HOST: &str = "https://maincloud.spacetimedb.com";
const DB_NAME: &str = "repro-cache-bug";
const NUM_UPDATE_CLIENTS: usize = 10;
const NUM_CHURN_CLIENTS: usize = 5;
const TEST_DURATION: Duration = Duration::from_secs(1200);

fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .format_timestamp_millis()
        .init();

    let bug_found = Arc::new(AtomicBool::new(false));
    let total_updates = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    log::info!(
        "Starting cache bug repro: {} update clients + {} churn clients",
        NUM_UPDATE_CLIENTS, NUM_CHURN_CLIENTS
    );

    let mut handles = Vec::new();

    // Spawn update clients — rapid field updates
    for i in 0..NUM_UPDATE_CLIENTS {
        let bug_found = bug_found.clone();
        let total_updates = total_updates.clone();
        let handle = std::thread::spawn(move || {
            run_update_client(i, bug_found, total_updates);
        });
        handles.push(handle);
        std::thread::sleep(Duration::from_millis(10));
    }

    // Spawn churn clients — connect/disconnect cycling
    for i in 0..NUM_CHURN_CLIENTS {
        let bug_found = bug_found.clone();
        let handle = std::thread::spawn(move || {
            run_churn_client(NUM_UPDATE_CLIENTS + i, bug_found);
        });
        handles.push(handle);
    }

    // Monitor progress
    loop {
        std::thread::sleep(Duration::from_secs(5));
        let elapsed = start.elapsed();
        let updates = total_updates.load(Ordering::Relaxed);
        log::info!(
            "[{:.0}s] Total updates sent: {}, rate: {:.0}/s",
            elapsed.as_secs_f64(),
            updates,
            updates as f64 / elapsed.as_secs_f64().max(0.001),
        );

        if bug_found.load(Ordering::Relaxed) {
            log::error!("BUG REPRODUCED! Check logs above for details.");
            break;
        }

        if elapsed > TEST_DURATION + Duration::from_secs(10) {
            log::info!("Test duration expired. Bug was NOT reproduced.");
            break;
        }
    }

    for handle in handles {
        handle.join().ok();
    }

    log::info!("Done. Total updates: {}", total_updates.load(Ordering::Relaxed));
}

/// Connect, subscribe, then hammer rapid updates with NO sleep between calls
fn run_update_client(client_id: usize, bug_found: Arc<AtomicBool>, total_updates: Arc<AtomicU64>) {
    let conn = connect_and_subscribe(client_id, &bug_found);
    let Some(conn) = conn else { return };

    log::info!("[client {}] Starting rapid updates (no sleep)", client_id);

    let mut counter: u64 = 0;
    let test_start = Instant::now();

    while test_start.elapsed() < TEST_DURATION && !bug_found.load(Ordering::Relaxed) {
        counter += 1;

        // Alternate between different update types
        match counter % 3 {
            0 => { conn.reducers.move_player(counter).ok(); }
            1 => { conn.reducers.set_name(format!("C{}-{}", client_id, counter)).ok(); }
            2 => { conn.reducers.add_credits(1).ok(); }
            _ => unreachable!(),
        }

        total_updates.fetch_add(1, Ordering::Relaxed);

        // Tiny yield to let SDK process messages, but keep it fast
        if counter % 100 == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    log::info!("[client {}] Done after {} updates", client_id, counter);
}

/// Repeatedly connect, subscribe, wait a bit, then disconnect — causing
/// connect/disconnect events that other clients' v_players subscriptions see
fn run_churn_client(client_id: usize, bug_found: Arc<AtomicBool>) {
    let mut cycle = 0;
    let test_start = Instant::now();

    while test_start.elapsed() < TEST_DURATION && !bug_found.load(Ordering::Relaxed) {
        cycle += 1;
        log::info!("[churn {}] Cycle {} — connecting", client_id, cycle);

        let connected = Arc::new(AtomicBool::new(false));
        let connected_flag = connected.clone();
        let cid = client_id;

        let conn = DbConnection::builder()
            .with_uri(HOST)
            .with_database_name(DB_NAME)
            .on_connect(move |conn, _identity, _token| {
                conn.subscription_builder()
                    .on_applied(move |_ctx| {
                        connected_flag.store(true, Ordering::SeqCst);
                    })
                    .add_query(|q| q.from.v_players())
                    .add_query(|q| q.from.v_my_player())
                    .subscribe();
            })
            .on_connect_error(move |_ctx, err| {
                log::error!("[churn {}] Connect error: {:?}", cid, err);
            })
            .build();

        let Ok(conn) = conn else {
            std::thread::sleep(Duration::from_millis(500));
            continue;
        };

        conn.run_threaded();

        // Wait for subscription
        let wait_start = Instant::now();
        while !connected.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(20));
            if wait_start.elapsed() > Duration::from_secs(5) {
                break;
            }
        }

        if connected.load(Ordering::SeqCst) {
            // Do a few rapid updates then disconnect
            for j in 0..50 {
                conn.reducers.move_player(j).ok();
                conn.reducers.add_credits(1).ok();
            }
            std::thread::sleep(Duration::from_millis(100));
        }

        // Disconnect by dropping the connection
        drop(conn);
        log::info!("[churn {}] Cycle {} — disconnected", client_id, cycle);

        std::thread::sleep(Duration::from_millis(200));
    }
}

fn connect_and_subscribe(client_id: usize, bug_found: &Arc<AtomicBool>) -> Option<DbConnection> {
    let connected = Arc::new(AtomicBool::new(false));
    let connected_flag = connected.clone();
    let bug_flag = bug_found.clone();
    let cid = client_id;

    let conn = DbConnection::builder()
        .with_uri(HOST)
        .with_database_name(DB_NAME)
        .on_connect(move |conn, identity, _token| {
            log::info!("[client {}] Connected as {:?}", cid, identity.to_hex().to_string());
            conn.subscription_builder()
                .on_applied(move |_ctx| {
                    log::info!("[client {}] Subscription applied", cid);
                    connected_flag.store(true, Ordering::SeqCst);
                })
                .add_query(|q| q.from.v_players())
                .add_query(|q| q.from.v_my_player())
                .subscribe();
        })
        .on_connect_error(move |_ctx, err| {
            log::error!("[client {}] Connect error: {:?}", cid, err);
        })
        .on_disconnect(move |_ctx, err| {
            if let Some(e) = err {
                log::error!("[client {}] Disconnected with error: {:?}", cid, e);
                bug_flag.store(true, Ordering::Relaxed);
            }
        })
        .build()
        .expect("Failed to connect");

    conn.run_threaded();

    // Wait for subscription
    let start = Instant::now();
    while !connected.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(50));
        if start.elapsed() > Duration::from_secs(10) {
            log::error!("[client {}] Timed out waiting for subscription", client_id);
            return None;
        }
    }

    Some(conn)
}
