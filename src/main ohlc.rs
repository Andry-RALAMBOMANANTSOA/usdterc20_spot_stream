use actix_web::{web, App, HttpServer};
use actix_cors::Cors;
use mongodb::{Client, options::ClientOptions};
use dotenv::dotenv;
use std::env;
use dashmap::DashMap;
use std::sync::atomic::AtomicBool;

use tokio::sync::mpsc;
use rmp_serde::Serializer;
use serde::Serialize;
use crate::structs::*;
use tokio::sync::Mutex;
use std::sync::Arc;
mod structs;
mod function;
mod websocket;
mod handler;
mod shared;
use shared_memory::*;
use crate::handler::*;
use crate::function::*;
use crate::websocket::*;
use crate::shared::*;
use std::thread;
use std::sync::mpsc as std_mpsc;
use tokio::time::{self, Duration,Instant};
use chrono::{Utc, Timelike,Datelike,Weekday, Duration as ChronoDuration,TimeZone};
use std::collections::BTreeMap;

fn get_next_timeframe_mark(timeframe: ChronoDuration) -> Instant {
    let now = Utc::now();

    // Calculate how much time has passed since the last multiple of the timeframe in seconds
    let timeframe_secs = timeframe.num_seconds();
    let current_timestamp_secs = now.timestamp();
    
    // Calculate how many seconds have passed since the last timeframe mark
    let seconds_since_last_mark = current_timestamp_secs % timeframe_secs;

    // Calculate the remaining time until the next mark
    let seconds_until_next_mark = if seconds_since_last_mark == 0 {
        0  // We're exactly on the mark
    } else {
        timeframe_secs - seconds_since_last_mark
    };

    // Return the Instant at the next mark
    Instant::now() + std::time::Duration::from_secs(seconds_until_next_mark as u64)
}

fn get_next_1month_mark() -> Instant {
    let now = Utc::now();

    // Calculate the start of the next month
    let next_month = if now.month() == 12 {
        now.with_month(1).unwrap().with_year(now.year() + 1).unwrap()
    } else {
        now.with_month(now.month() + 1).unwrap()
    };

    let next_month_start = next_month.with_day(1).unwrap().with_hour(0).unwrap().with_minute(0).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap();
    let seconds_until_next_month = next_month_start.timestamp() - now.timestamp();

    Instant::now() + std::time::Duration::from_secs(seconds_until_next_month as u64)
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    dotenv().ok();
  
    let segment_market = env::var("SHMEM_MARKET")
    .expect("Failed to get SHMEM_MARKET");
let server_url = env::var("SERVER_URL")
.expect("Failed to get SERVER URL");
let market_name = env::var("MARKET_NAME")
.expect("Failed to get MARKET_NAME");

let mongo_uri = env::var("MONGO_URI").expect("MONGO_URI must be set");
let db_name = env::var("DB_UDATA").expect("DB_DATA must be set");
let client_options = ClientOptions::parse(&mongo_uri).await.expect("Failed to parse MongoDB URI");
let client = Client::with_options(client_options).expect("Failed to initialize MongoDB client");
let db = client.database(&db_name);

let (tx_last, mut rx_last) = tokio::sync::mpsc::unbounded_channel::<Last>();
let (tx_mbpevent, mut rx_mbpevent) = tokio::sync::mpsc::unbounded_channel::<MBPEvents>();
let (tx_nbbo, mut rx_nbbo) = tokio::sync::mpsc::unbounded_channel::<NBBO>();
let (tx_tns, mut rx_tns) = tokio::sync::mpsc::unbounded_channel::<TimeSale>();
let (tx_volume, mut rx_volume) = tokio::sync::mpsc::unbounded_channel::<Volume>();
let (tx_fullob, mut rx_fullob) = tokio::sync::mpsc::unbounded_channel::<FullOB>();

let (tx_last_b, _rx) = tokio::sync::broadcast::channel(1000);
let (tx_volume_b, _rx) = tokio::sync::broadcast::channel(1000);

let mut rx_last_1min = tx_last_b.subscribe();
let mut rx_last_5min = tx_last_b.subscribe();
let mut rx_last_15min = tx_last_b.subscribe();
let mut rx_last_30min = tx_last_b.subscribe();
let mut rx_last_1h = tx_last_b.subscribe();
let mut rx_last_4h = tx_last_b.subscribe();
let mut rx_last_1d = tx_last_b.subscribe();
let mut rx_last_1w = tx_last_b.subscribe();
let mut rx_last_1m = tx_last_b.subscribe();

// Subscribe to the volume channel for different timeframes
let mut rx_volume_1min = tx_volume_b.subscribe();
let mut rx_volume_5min = tx_volume_b.subscribe();
let mut rx_volume_15min = tx_volume_b.subscribe();
let mut rx_volume_30min = tx_volume_b.subscribe();
let mut rx_volume_1h = tx_volume_b.subscribe();
let mut rx_volume_4h = tx_volume_b.subscribe();
let mut rx_volume_11 = tx_volume_b.subscribe();
let mut rx_volume_1w = tx_volume_b.subscribe();
let mut rx_volume_1m = tx_volume_b.subscribe();

let ws_connections : WsConnections = Arc::new(DashMap::new());
let ws_connections_t = ws_connections.clone();
let  connection_type_map : ConnectionTypeMap = Arc::new(DashMap::new());
let  connection_type_map_t = connection_type_map.clone();


let db1 = db.clone();
let db2 = db.clone();
let db3 = db.clone();
let db4 = db.clone();
let db5 = db.clone();
let db6 = db.clone();
let db7 = db.clone();
let db8 = db.clone();
let db9 = db.clone();
let db10 = db.clone();
let db11 = db.clone();
let db12 = db.clone();
let db13 = db.clone();
let db14 = db.clone();
let db15 = db.clone();
    let market_segment_name = format!("{}/{}", market_name, segment_market);

    tokio::spawn(async move{ //Last
        let coll_h_last = match env::var("COLL_H_LAST") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
        while let Some(msg) = rx_last.recv().await {
            if let Err(err) = insert_document_collection(&db1, &coll_h_last, &msg).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }
    
            // Serialize the message to JSON
            let json_data = match serde_json::to_string(&msg) {
                Ok(data) => data,
                Err(err) => {
                    eprintln!("JSON_SERIALIZATION_FAILURE: {}", err);
                    continue;  // Continue to the next iteration if serialization fails
                }
            };
    
            if let Some(session_ids) = connection_type_map_t.get(&ConnectionType::Last) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t.get_mut(&session_id) {
                        let session = session.value_mut();
                        
                        // Send the message to the session
                        if let Err(e) = session.text(json_data.clone()).await {
                            eprintln!("Failed to send message to session {}: {:?}", session_id, e);
                        }
                    } else {
                        eprintln!("Session not found for ID: {}", session_id);
                    }
                }
            }    
            if let Err(err) = tx_last_b.send(msg) {
                eprintln!("Failed to send message: {:?}", err);
            }
        }
    });
    tokio::spawn(async move{ // Mbpevent
        let coll_h_mbpevent = match env::var("COLL_H_MBP_EVENT") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_mbpevent.recv().await {
            if let Err(err) = insert_document_collection(&db2, &coll_h_mbpevent, &msg).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }
    
            // Serialize the message to JSON
            let json_data = match serde_json::to_string(&msg) {
                Ok(data) => data,
                Err(err) => {
                    eprintln!("JSON_SERIALIZATION_FAILURE: {}", err);
                    continue;  // Continue to the next iteration if serialization fails
                }
            };
    
            if let Some(session_ids) = connection_type_map_t.get(&ConnectionType::MbpEvent) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t.get_mut(&session_id) {
                        let session = session.value_mut();
                        
                        // Send the message to the session
                        if let Err(e) = session.text(json_data.clone()).await {
                            eprintln!("Failed to send message to session {}: {:?}", session_id, e);
                        }
                    } else {
                        eprintln!("Session not found for ID: {}", session_id);
                    }
                }
            }  
        }
    });
    tokio::spawn(async move{ //nbbo
        let coll_h_nbbo = match env::var("COLL_H_NBBO") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_nbbo.recv().await {
            if let Err(err) = insert_document_collection(&db3, &coll_h_nbbo, &msg).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }
    
            // Serialize the message to JSON
            let json_data = match serde_json::to_string(&msg) {
                Ok(data) => data,
                Err(err) => {
                    eprintln!("JSON_SERIALIZATION_FAILURE: {}", err);
                    continue;  // Continue to the next iteration if serialization fails
                }
            };
    
            if let Some(session_ids) = connection_type_map_t.get(&ConnectionType::Nbbo) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t.get_mut(&session_id) {
                        let session = session.value_mut();
                        
                        // Send the message to the session
                        if let Err(e) = session.text(json_data.clone()).await {
                            eprintln!("Failed to send message to session {}: {:?}", session_id, e);
                        }
                    } else {
                        eprintln!("Session not found for ID: {}", session_id);
                    }
                }
            }  
        }
    });
    tokio::spawn(async move{ //TNS
        let coll_h_tns = match env::var("COLL_H_TNS") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_tns.recv().await {
            if let Err(err) = insert_document_collection(&db4, &coll_h_tns, &msg).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }
    
            // Serialize the message to JSON
            let json_data = match serde_json::to_string(&msg) {
                Ok(data) => data,
                Err(err) => {
                    eprintln!("JSON_SERIALIZATION_FAILURE: {}", err);
                    continue;  // Continue to the next iteration if serialization fails
                }
            };
    
            if let Some(session_ids) = connection_type_map_t.get(&ConnectionType::Tns) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t.get_mut(&session_id) {
                        let session = session.value_mut();
                        
                        // Send the message to the session
                        if let Err(e) = session.text(json_data.clone()).await {
                            eprintln!("Failed to send message to session {}: {:?}", session_id, e);
                        }
                    } else {
                        eprintln!("Session not found for ID: {}", session_id);
                    }
                }
            }  
        }
    });
    tokio::spawn(async move{ //volume
        let coll_h_volume = match env::var("COLL_H_VOLUME") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_volume.recv().await {
            if let Err(err) = insert_document_collection(&db5, &coll_h_volume, &msg).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }
    
            // Serialize the message to JSON
            let json_data = match serde_json::to_string(&msg) {
                Ok(data) => data,
                Err(err) => {
                    eprintln!("JSON_SERIALIZATION_FAILURE: {}", err);
                    continue;  // Continue to the next iteration if serialization fails
                }
            };
    
            if let Some(session_ids) = connection_type_map_t.get(&ConnectionType::Volume) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t.get_mut(&session_id) {
                        let session = session.value_mut();
                        
                        // Send the message to the session
                        if let Err(e) = session.text(json_data.clone()).await {
                            eprintln!("Failed to send message to session {}: {:?}", session_id, e);
                        }
                    } else {
                        eprintln!("Session not found for ID: {}", session_id);
                    }
                }
            }  
            if let Err(err) = tx_volume_b.send(msg) {
                eprintln!("Failed to send message: {:?}", err);
            }
        }
    });
    tokio::spawn(async move{ //fullob
        let coll_fullob = match env::var("COLL_FULLOB") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_fullob.recv().await {
            if let Err(err) = overwrite_document(&db6, &coll_fullob, &msg).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }    
        }
    });
    tokio::spawn(async move {//1min
        let coll_last_time = match env::var("COLL_LAST_TIME") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return ;
            }
        };
        let coll_h_last = match env::var("COLL_H_LAST") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return ;
            }
        };
        let coll_h_volume: String = match env::var("COLL_H_VOLUME") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return ;
            }
        };
        let coll_1min_ohlcv: String = match env::var("COLL_1MIN_OHLCV") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return ;
            }
        };
        let coll_1min_vp: String = match env::var("COLL_1MIN_VP") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return ;
            }
        };
        loop {
            // Get the current UTC time
            let now = Utc::now();

            // Calculate the time until the next full minute
            let millis_to_next_minute = (60 - now.second()) as u64 * 1000 - now.timestamp_subsec_millis() as u64;

            // Sleep until the next full minute
            time::sleep(Duration::from_millis(millis_to_next_minute)).await;

            let last_time_doc: Option<LastTime> = match fetch_one_document::<LastTime>(&db7, &coll_last_time).await {
                Ok(doc) => doc,
                Err(err) => {
                    eprintln!("Error fetching last time document: {}", err);
                    continue; // Skip this iteration on error
                }
            };
            let last_time = last_time_doc.map_or(0, |doc| doc.last_time);

            let last_documents = match fetch_documents_after_last_time::<Last>(&db7, &coll_h_last, last_time).await {
                Ok(Some(docs)) => docs,
                Ok(None) => {
                    eprintln!("No last documents found.");
                    Vec::new() // If no documents found, initialize an empty vector
                }
                Err(err) => {
                    eprintln!("Error fetching last documents: {}", err);
                    continue; // Skip this iteration on error
                }
            };
    
            let mut open_price = 0;
            let mut close_price = 0;
            let mut highest_price = 0;
            let mut lowest_price = 0;
            let mut cumulative_buy_volume = 0.0;
            let mut cumulative_sell_volume = 0.0;
            let mut highest_unix_time = last_time;
            let mut volume_points: BTreeMap<i32, VolumeData> = BTreeMap::new();
    
            if last_documents.is_empty() {
                // If last_documents is empty, try to fetch the most recent document at the exact last time
                match fetch_documents_exact_last_time::<Last>(&db7, &coll_h_last, last_time).await {
                    Ok(Some(last_doc)) => {
                        // Use the close price from the most recent document as open, high, low, and close
                        close_price = last_doc.price;
                        open_price = close_price;
                        highest_price = close_price;
                        lowest_price = close_price;
                        volume_points.insert(close_price, VolumeData::new(0.0, 0.0));
                    }
                    Ok(None) => {
                        // If no documents are found, set all prices and volumes to 0
                        eprintln!("No documents found, setting prices and volumes to 0.");
                        volume_points.insert(0, VolumeData::new(0.0, 0.0));
                    }
                    Err(err) => {
                        eprintln!("Error fetching exact last time document: {}", err);
                        continue; // Skip this iteration on error
                    }
                }
            } else {
                // Process the last_documents as normal
                highest_price = i32::MIN;
                lowest_price = i32::MAX;
                for doc in &last_documents {
                    if doc.unix_time > highest_unix_time {
                        highest_unix_time = doc.unix_time;
                        close_price = doc.price; // Close price is the price at the highest unix_time
                    }
    
                    if doc.price < lowest_price  {
                        lowest_price = doc.price; // Lowest price
                    }
    
                    if doc.price > highest_price {
                        highest_price = doc.price; // Highest price
                    }
                }
    
                // Open price is the price at the lowest unix_time
                if let Some(first_doc) = last_documents.iter().min_by_key(|d| d.unix_time) {
                    open_price = first_doc.price;
                }
    
                // Fetch and process volume documents as normal
                let volume_documents = match fetch_documents_after_last_time::<Volume>(&db7, &coll_h_volume, last_time).await {
                    Ok(Some(docs)) => docs,
                    Ok(None) => {
                        eprintln!("No volume documents found.");
                       Vec::new() // If no documents found, initialize an empty vector
                    }
                    Err(err) => {
                        eprintln!("Error fetching volume documents: {}", err);
                        continue; // Skip this iteration on error
                    }
                };
    
                for volume_doc in &volume_documents {
                    if volume_doc.unix_time > highest_unix_time {
                        highest_unix_time = volume_doc.unix_time;
                    }
                    cumulative_buy_volume += volume_doc.buy_volume;
                    cumulative_sell_volume += volume_doc.sell_volume;
    
                    let entry = volume_points.entry(volume_doc.price).or_insert(VolumeData::new(0.0, 0.0));
                    entry.update(volume_doc.buy_volume, volume_doc.sell_volume);
                }
            }
            let differential_volume = cumulative_buy_volume - cumulative_sell_volume;
            let total_volume = cumulative_buy_volume + cumulative_sell_volume;

            let last_time_u = LastTime {
                last_time:highest_unix_time,
            };

            if let Err(err) = overwrite_document(&db7, &coll_last_time, &last_time_u).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue; // Continue to the next iteration even if insertion fails
            }

            let current_datetime = Utc::now().timestamp();
            let ohlcv = OHLCV {
                datetime: current_datetime.clone(),
                market: last_documents.get(0).map_or("Unknown".to_string(), |doc| doc.market.clone()),
                open: open_price,
                high: highest_price,
                low: lowest_price,
                close: close_price,
                buy_volume: cumulative_buy_volume,
                sell_volume: cumulative_sell_volume,
                differential_volume,
                total_volume,
            };

            let vp = VP {
                datetime: current_datetime,
                market: last_documents.get(0).map_or("Unknown".to_string(), |doc| doc.market.clone()),
                volume_points,
            };

            if let Err(err) = insert_document_collection(&db7, &coll_1min_ohlcv, &ohlcv).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }
            if let Err(err) = insert_document_collection(&db7, &coll_1min_vp, &vp).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }
        }
    });
    tokio::spawn(async move { //5min
       
        let coll_5min_ohlcv: String = match env::var("COLL_5MIN_OHLCV") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return ;
            }
        };
        let coll_5min_vp: String = match env::var("COLL_5MIN_VP") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return ;
            }
        };
        let mut open_price = 0;
        let mut close_price = 0;
        let mut highest_price = 0;
        let mut lowest_price = 0;
        let mut cumulative_buy_volume = 0.0;
        let mut cumulative_sell_volume = 0.0;
        let mut volume_points: BTreeMap<i32, VolumeData> = BTreeMap::new();
        loop {
            tokio::select! {
                // Receive last price updates for 5min
                Ok(last_msg) = rx_last_5min.recv() => {
                    if open_price == 0 {
                        open_price = last_msg.price; // Set open price
                    }
                    close_price = last_msg.price; // Set close price as latest
                    highest_price = highest_price.max(last_msg.price);
                    lowest_price = if lowest_price == 0 { last_msg.price } else { lowest_price.min(last_msg.price) };
    
                    // Send progressing update
                    let progressing_data = OHLCV {
                        state: "progressing".to_string(),
                        datetime: Utc::now().timestamp(),
                        timeframe: "5min".to_string(),
                        market: last_msg.market.clone(),
                        open: open_price,
                        high: highest_price,
                        low: lowest_price,
                        close: close_price,
                        buy_volume: cumulative_buy_volume,
                        sell_volume: cumulative_sell_volume,
                        differential_volume: cumulative_buy_volume - cumulative_sell_volume,
                        total_volume: cumulative_buy_volume + cumulative_sell_volume,
                    };
    
                    let json_ohlcv_data = serde_json::to_string(&progressing_data).unwrap();
                    broadcast_ohlcv_data(json_ohlcv_data, &ConnectionType::Ohlc5min, &ws_connections_t, &connection_type_map_t).await;
    
                    
                },
    
                Err(e) = rx_last_5min.recv() => {
                    eprintln!("Error receiving last price: {:?}", e);
                },
    
                // Receive volume updates for 5min
                Ok(volume_msg) = rx_volume_5min.recv() => {
                    cumulative_buy_volume += volume_msg.buy_volume;
                    cumulative_sell_volume += volume_msg.sell_volume;
    
                    // Update volume points for specific price
                    let entry = volume_points.entry(volume_msg.price).or_insert(VolumeData {
                        buy_volume: 0.0,
                        sell_volume: 0.0,
                        differential_volume: 0.0,
                    });
                    entry.buy_volume += volume_msg.buy_volume;
                    entry.sell_volume += volume_msg.sell_volume;
                    entry.differential_volume = entry.buy_volume - entry.sell_volume;
    
                    // Send progressing VP update
                    let progressing_vp = VP {
                        state: "progressing".to_string(),
                        datetime: Utc::now().timestamp(),
                        timeframe: "5min".to_string(),
                        market: volume_msg.market.clone(),
                        volume_points: volume_points.clone(),
                    };
    
                    let json_vp_data = serde_json::to_string(&progressing_vp).unwrap();
                    broadcast_vp_data(json_vp_data, &ConnectionType::Vp5min, &ws_connections_t, &connection_type_map_t).await;
                },
    
                Err(e) = rx_volume_5min.recv() => {
                    eprintln!("Error receiving volume data: {:?}", e);
                }
            }
    
            _ = tokio::time::sleep_until(get_next_5min_mark()) => {
                // It's time to finalize and broadcast OHLCV and VP with "completed" state

                // OHLCV completed
                let ohlcv_completed = OHLCV {
                    state: "completed".to_string(),
                    datetime: Utc::now().timestamp(),
                    timeframe: "5min".to_string(),
                    market: "market".to_string(),  // Assuming the market comes from the last_msg
                    open: open_price,
                    high: highest_price,
                    low: lowest_price,
                    close: close_price,
                    buy_volume: cumulative_buy_volume,
                    sell_volume: cumulative_sell_volume,
                    differential_volume: cumulative_buy_volume - cumulative_sell_volume,
                    total_volume: cumulative_buy_volume + cumulative_sell_volume,
                };

                let json_ohlcv_completed = serde_json::to_string(&ohlcv_completed).unwrap();
                broadcast_ohlcv_data(json_ohlcv_completed, &ConnectionType::Ohlc5min, &ws_connections_t, &connection_type_map_t).await;

                // VP completed
                let vp_completed = VP {
            
                    state: "completed".to_string(),
                    datetime: Utc::now().timestamp(),
                    timeframe: "5min".to_string(),
                    market: "market".to_string(),  // Assuming the market comes from the last_msg
                    volume_points: volume_points.clone(),
                };

                let json_vp_completed = serde_json::to_string(&vp_completed).unwrap();
                broadcast_vp_data(json_vp_completed, &ConnectionType::Vp5min, &ws_connections_t, &connection_type_map_t).await;

                // Reset OHLCV and VP for the next 5-minute window
                open_price = close_price;  // Carry forward last close price to the next open price
                highest_price = close_price;  // Reset high to last close
                lowest_price = close_price;  // Reset low to last close
                cumulative_buy_volume = 0.0;  // Reset volumes
                cumulative_sell_volume = 0.0;
                volume_points.clear();  // Clear volume points for the new 5-minute window
            }
        }
        
    });
    tokio::spawn(async move {//15min
        loop {
            // Get the current UTC time
            let now = Utc::now();

            // Get the current minute
            let current_minute = now.minute();

            // Check if it's a true 15-minute interval (e.g., 15:15, 15:30, 15:45, etc.)
            if current_minute % 15 == 0 {
                println!("It's a true 15-minute interval: Current UTC time: {}", now);

                // Perform your action here, since it's exactly on a 15-minute boundary
            }

           // Calculate the next 15-minute mark
        let next_15_min_mark = if now.minute() < 15 {
            now.with_minute(15).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap()
        } else if now.minute() < 30 {
            now.with_minute(30).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap()
        } else if now.minute() < 45 {
            now.with_minute(45).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap()
        } else {
            now.with_minute(0).unwrap().with_hour(now.hour() + 1).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap()
        };

        // Calculate the duration until the next 15-minute mark
        let duration_until_next_15_min_mark = next_15_min_mark.signed_duration_since(now).to_std().unwrap();

        // Sleep until the next 15-minute mark
        time::sleep(duration_until_next_15_min_mark).await;
        }
    });
    tokio::spawn(async move {//30min
        loop {
            // Get the current UTC time
            let now = Utc::now();

            // Get the current minute
            let current_minute = now.minute();

            // Check if it's a true 30-minute interval (e.g., 15:30, 16:00, 16:30, etc.)
            if current_minute % 30 == 0 {
                println!("It's a true 30-minute interval: Current UTC time: {}", now);

                // Perform your action here, since it's exactly on a 30-minute boundary
            }

           // Calculate the next 30-minute mark
        let next_30_min_mark = if now.minute() < 30 {
            now.with_minute(30).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap()
        } else {
            now.with_minute(0).unwrap().with_hour(now.hour() + 1).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap()
        };

        // Calculate the duration until the next 30-minute mark
        let duration_until_next_30_min_mark = next_30_min_mark.signed_duration_since(now).to_std().unwrap();

        // Sleep until the next 30-minute mark
        time::sleep(duration_until_next_30_min_mark).await;
        }
    });
    tokio::spawn(async move {//1h
        loop {
            // Get the current UTC time
            let now = Utc::now();

            // Check if it's a true hour (i.e., when minutes are 0)
            if now.minute() == 0 {
                println!("It's a true hour: Current UTC time: {}", now);

                // Perform your action here, since it's exactly on the hour
            }

           // Calculate the next hour mark
        let next_hour_mark = now
        .with_minute(0)
        .unwrap()
        .with_second(0)
        .unwrap()
        .with_nanosecond(0)
        .unwrap()
        + ChronoDuration::hours(1);

    // Calculate the duration until the next hour
    let duration_until_next_hour = next_hour_mark.signed_duration_since(now).to_std().unwrap();

    // Sleep until the next hour mark
    time::sleep(duration_until_next_hour).await;
        }
    });
    tokio::spawn(async move {//4h
        loop {
            // Get the current UTC time
            let now = Utc::now();

        // Calculate the next 4-hour mark
        let next_4_hour_mark = {
            let next_hour = (now.hour() / 4 + 1) * 4 % 24; // Next 4-hour mark
            let next_day = if next_hour == 0 { now.date_naive().succ_opt().unwrap() } else { now.date_naive() };
            Utc.from_utc_datetime(&next_day.and_hms_opt(next_hour, 0, 0).unwrap())
        };

        // Calculate the duration until the next 4-hour mark
        let duration_until_next_4_hour_mark = next_4_hour_mark.signed_duration_since(now).to_std().unwrap();

        // Check if we're at the next 4-hour mark
        if now.hour() % 4 == 0 && now.minute() == 0 {
            println!("It's a true 4-hour interval: Current UTC time: {}", now);
            // Perform your action here
        }

        // Sleep until the next 4-hour mark
        time::sleep(duration_until_next_4_hour_mark).await;
        }
    });
    tokio::spawn(async move {//1D
        loop {
            // Get the current UTC time
            let now = Utc::now();

            // Check if it's midnight
            if now.hour() == 0 && now.minute() == 0  {
                println!("It's a new day: Current UTC time: {}", now);

                // Perform your action here since it's midnight
            }

            // Calculate the time until the next midnight (00:00)
            let next_midnight = now.with_hour(24).unwrap().with_minute(0).unwrap().with_second(0).unwrap();
            let duration_until_next_midnight = next_midnight.signed_duration_since(now).to_std().unwrap();

            // Sleep until the next midnight
            time::sleep(duration_until_next_midnight).await;
        }
    });
    tokio::spawn(async move { //1w
        loop {
            // Get the current UTC time
            let now = Utc::now();
    
            // Check if it's Sunday and midnight (00:00)
            if now.weekday() == Weekday::Sun && now.hour() == 0 && now.minute() == 0 {
                println!("It's Sunday at 00:00 UTC: Current UTC time: {}", now);
    
                // Perform your action here since it's Sunday at midnight
            }
    
            let next_sunday_midnight = if now.weekday() == Weekday::Sun && now.hour() == 0 && now.minute() == 0 {
                // If it's already Sunday at 00:00, set to the next week's Sunday
                now + ChronoDuration::weeks(1)
            } else {
                // Calculate how many days until the next Sunday
                let days_until_next_sunday = (Weekday::Sun.num_days_from_monday() + 7 - now.weekday().num_days_from_monday()) % 7;
                now + ChronoDuration::days(days_until_next_sunday.into())
            }.with_hour(0).unwrap().with_minute(0).unwrap().with_second(0).unwrap().with_nanosecond(0).unwrap();
    
            // Calculate the duration between now and the next Sunday at midnight
            let duration_until_next_sunday_midnight = next_sunday_midnight.signed_duration_since(now).to_std().unwrap();
    
            // Sleep until the next Sunday at midnight
            time::sleep(duration_until_next_sunday_midnight).await;
        }
    });
    tokio::spawn(async move {//1month
        loop {
            // Get the current UTC time
            let now = Utc::now();

            // Check if it's the first day of the month at any hour
            if now.day() == 1 && now.hour() == 0 && now.minute() == 0 {
                println!("It's the first day of the month: Current UTC time: {}", now);

                // Perform your action here since it's the first day of the month
            }
            let next_month = if now.month() == 12 {
                now.with_year(now.year() + 1).unwrap().with_month(1).unwrap().with_day(1).unwrap()
            } else {
                now.with_month(now.month() + 1).unwrap().with_day(1).unwrap()
            };
            let next_first_of_month = next_month
                .with_hour(0).unwrap()
                .with_minute(0).unwrap()
                .with_second(0).unwrap()
                .with_nanosecond(0).unwrap();
    
            // Calculate the duration between now and the next first day of the month at 00:00
            let duration_until_next_first_of_month = next_first_of_month.signed_duration_since(now);
            let duration_std = duration_until_next_first_of_month.to_std().unwrap();
    
            // Sleep until the next first day of the month
            time::sleep(duration_std).await;
        }
    });

    thread::spawn(move || {
        let my_shmem = match ocsm(&market_segment_name) {
            Ok(shmem) => shmem,
            Err(e) => {
                eprintln!("Error opening/creating shared memory for market: {:?}", e);
                return;
            }
        };

        let (data_written_flag, ok_flag, data_buf) = smproc(&my_shmem);

        loop {
            // Wait until data is available
            wait_data(data_written_flag);
                // Deserialize the order from shared memory
                match rmp_serde::from_slice::<Structs>(data_buf) {
                    Ok(msg) => {

                        match msg {

           
                Structs::Last(last_d) => {

                    if let Err(e) = tx_last.send(last_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                    // Serialize to JSON and broadcast to the last connections
                    //let json_data = serde_json::to_string(&last_data).unwrap();
                    //broadcast_to_ws_connections(&last_connections, json_data).await;
                }
                Structs::MBPEvents(mbpe_d) => {
                    if let Err(e) = tx_mbpevent.send(mbpe_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                }
                Structs::NBBO(nbbo_d) => {
                    if let Err(e) = tx_nbbo.send(nbbo_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                }
                Structs::TimeSale(tns_d) => {
                    if let Err(e) = tx_tns.send(tns_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                }
                Structs::Volume(volume_d) => {
                    if let Err(e) = tx_volume.send(volume_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                }
                Structs::FullOB(fullob_d) => {
                    if let Err(e) = tx_fullob.send(fullob_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                }
              
            }
            
        }
        Err(e) => {
            eprintln!("Failed to deserialize message: {:?}", e);
        }
    }
    resetdata_sendok(data_written_flag, ok_flag);
    // Sleep for a short duration to avoid busy waiting
    thread::sleep(Duration::from_micros(10));
    }
    });
    
     


    HttpServer::new(move || {
        let cors = Cors::default()
            
            .allow_any_origin()
            .allow_any_method()
            .allow_any_header()
            .supports_credentials()
            .max_age(3600);
 
        App::new()
            .wrap(cors)
            //.app_data(web::Data::new(tx_tokio.clone()))
            .app_data(web::Data::new(db.clone())) 
            .app_data(web::Data::new(ws_connections.clone()))
            .app_data(web::Data::new(connection_type_map.clone()))
            
            .route(&format!("/history_last/{}", market_name), web::post().to(history_last))
            .route(&format!("/history_nbbo/{}", market_name), web::post().to(history_nbbo))
            .route(&format!("/history_tns/{}", market_name), web::post().to(history_tns))
            .route(&format!("/history_mbpevent/{}", market_name), web::post().to(history_mbpevent))
            .route(&format!("/history_volume/{}", market_name), web::post().to(history_volume))
            .route(&format!("/ohlcv_1h/{}", market_name), web::post().to(ohlcv_1h))
            .route(&format!("/vp_1h/{}", market_name), web::post().to(vp_1h))
            .route(&format!("/ohlcv_1j/{}", market_name), web::post().to(ohlcv_1j))
            .route(&format!("/vp_1j/{}", market_name), web::post().to(vp_1j))
            .route(&format!("/ohlcv_1m/{}", market_name), web::post().to(ohlcv_1m))
            .route(&format!("/vp_1m/{}", market_name), web::post().to(vp_1m))
            .route(&format!("/ohlcv_1min/{}", market_name), web::post().to(ohlcv_1min))
            .route(&format!("/vp_1min/{}", market_name), web::post().to(vp_1min))
            .route(&format!("/ohlcv_15min/{}", market_name), web::post().to(ohlcv_15min))
            .route(&format!("/vp_15min/{}", market_name), web::post().to(vp_15min))
            .route(&format!("/ohlcv_30min/{}", market_name), web::post().to(ohlcv_30min))
            .route(&format!("/vp_30min/{}", market_name), web::post().to(vp_30min))
            .route(&format!("/ohlcv_4h/{}", market_name), web::post().to(ohlcv_4h))
            .route(&format!("/vp_4h/{}", market_name), web::post().to(vp_4h))
            .route(&format!("/ohlcv_5min/{}", market_name), web::post().to(ohlcv_5min))
            .route(&format!("/vp_5min/{}", market_name), web::post().to(vp_5min))
            .route(&format!("/full_ob/{}", market_name), web::get().to(full_ob))

             // WebSocket routes
            .route(&format!("/ws/last_rt/{}",market_name), web::get().to(last_handler))
            .route(&format!("/ws/mbp_event_rt/{}",market_name), web::get().to(mbp_event_handler))
            .route(&format!("/ws/best_bid_offer_rt/{}",market_name), web::get().to(nbbo_handler))
            .route(&format!("/ws/volume_rt/{}",market_name), web::get().to(volume_handler))
            .route(&format!("/ws/time_sale_rt/{}",market_name), web::get().to(tns_handler))
            // OHLC Handlers
            .route(&format!("/ws/ohlc1min_rt/{}", market_name), web::get().to(ohlc1min_handler))
            .route(&format!("/ws/ohlc5min_rt/{}", market_name), web::get().to(ohlc5min_handler))
            .route(&format!("/ws/ohlc15min_rt/{}", market_name), web::get().to(ohlc15min_handler))
            .route(&format!("/ws/ohlc30min_rt/{}", market_name), web::get().to(ohlc30min_handler))
            .route(&format!("/ws/ohlc1h_rt/{}", market_name), web::get().to(ohlc1h_handler))
            .route(&format!("/ws/ohlc4h_rt/{}", market_name), web::get().to(ohlc4h_handler))
            .route(&format!("/ws/ohlc1d_rt/{}", market_name), web::get().to(ohlc1d_handler))
            .route(&format!("/ws/ohlc1w_rt/{}", market_name), web::get().to(ohlc1w_handler))
            .route(&format!("/ws/ohlc1m_rt/{}", market_name), web::get().to(ohlc1m_handler))

            // Volume Profile Handlers
            .route(&format!("/ws/vp1min_rt/{}", market_name), web::get().to(vp1min_handler))
            .route(&format!("/ws/vp5min_rt/{}", market_name), web::get().to(vp5min_handler))
            .route(&format!("/ws/vp15min_rt/{}", market_name), web::get().to(vp15min_handler))
            .route(&format!("/ws/vp30min_rt/{}", market_name), web::get().to(vp30min_handler))
            .route(&format!("/ws/vp1h_rt/{}", market_name), web::get().to(vp1h_handler))
            .route(&format!("/ws/vp4h_rt/{}", market_name), web::get().to(vp4h_handler))
            .route(&format!("/ws/vp1d_rt/{}", market_name), web::get().to(vp1d_handler))
            .route(&format!("/ws/vp1w_rt/{}", market_name), web::get().to(vp1w_handler))
            .route(&format!("/ws/vp1m_rt/{}", market_name), web::get().to(vp1m_handler))
    })
    .bind(server_url)?
    .run()
    .await
}
