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
use shared_structs::*;
use tokio::sync::Mutex;
use std::sync::Arc;
//mod structs_no;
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
let (tx_interestevent, mut rx_interestevent) = tokio::sync::mpsc::unbounded_channel::<InterestEvents>();
let (tx_bbo, mut rx_bbo) = tokio::sync::mpsc::unbounded_channel::<BBO>();
let (tx_tns, mut rx_tns) = tokio::sync::mpsc::unbounded_channel::<TimeSale>();
let (tx_volume, mut rx_volume) = tokio::sync::mpsc::unbounded_channel::<Volume>();
let (tx_fullob, mut rx_fullob) = tokio::sync::mpsc::unbounded_channel::<FullOB>();
let (tx_fullinterest, mut rx_fullinterest) = tokio::sync::mpsc::unbounded_channel::<FullInterest>();

let (tx_last_b, _rx) = tokio::sync::broadcast::channel(1000);
let (tx_volume_b, _rx) = tokio::sync::broadcast::channel(1000);



let ws_connections : WsConnections = Arc::new(DashMap::new());
let ws_connections_t = ws_connections.clone();
let ws_connections_t2 = ws_connections.clone();
let ws_connections_t3 = ws_connections.clone();
let ws_connections_t4 = ws_connections.clone();
let ws_connections_t5 = ws_connections.clone();
let ws_connections_t6 = ws_connections.clone();
let ws_connections_t7 = ws_connections.clone();
let  connection_type_map : ConnectionTypeMap = Arc::new(DashMap::new());
let  connection_type_map_t = connection_type_map.clone();
let  connection_type_map_t2 = connection_type_map.clone();
let  connection_type_map_t3 = connection_type_map.clone();
let  connection_type_map_t4 = connection_type_map.clone();
let  connection_type_map_t5 = connection_type_map.clone();
let  connection_type_map_t6 = connection_type_map.clone();
let  connection_type_map_t7 = connection_type_map.clone();


let db1 = db.clone();
let db2 = db.clone();
let db3 = db.clone();
let db4 = db.clone();
let db5 = db.clone();
let db6 = db.clone();
let db7 = db.clone();
let db8 = db.clone();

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
    
            if let Some(session_ids) = connection_type_map_t2.get(&ConnectionType::MbpEvent) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t2.get_mut(&session_id) {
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
    tokio::spawn(async move{ // Interestevent
        let coll_h_interestevent = match env::var("COLL_H_INTEREST_EVENT") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_interestevent.recv().await {
            if let Err(err) = insert_document_collection(&db7, &coll_h_interestevent, &msg).await {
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
    
            if let Some(session_ids) = connection_type_map_t6.get(&ConnectionType::InterestEvent) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t6.get_mut(&session_id) {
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
    tokio::spawn(async move{ //bbo
        let coll_h_bbo = match env::var("COLL_H_BBO") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_bbo.recv().await {
            if let Err(err) = insert_document_collection(&db3, &coll_h_bbo, &msg).await {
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
    
            if let Some(session_ids) = connection_type_map_t3.get(&ConnectionType::Nbbo) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t3.get_mut(&session_id) {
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
    
            if let Some(session_ids) = connection_type_map_t4.get(&ConnectionType::Tns) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t4.get_mut(&session_id) {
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
    
            if let Some(session_ids) = connection_type_map_t5.get(&ConnectionType::Volume) {
                for session_id in session_ids.value().iter() {
                    let session_id = session_id.clone();
                    // Retrieve the session from ws_connections using the session_id
                    if let Some(mut session) = ws_connections_t5.get_mut(&session_id) {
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
        let coll_fullob = match env::var("COLL_FULL_OB") {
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
    tokio::spawn(async move{ //fullinterest
        let coll_fullinterest = match env::var("COLL_FULL_INTEREST") {
            Ok(name) => name,
            Err(err) => {
                eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
                return;  // Exit the task on error
            }
        };
           
        while let Some(msg) = rx_fullinterest.recv().await {
            if let Err(err) = overwrite_document(&db8, &coll_fullinterest, &msg).await {
                eprintln!("DATABASE_INSERTION_FAILURE: {}", err);
                continue;  // Continue to the next iteration even if insertion fails
            }    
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
                Structs::InterestEvents(intereste_d) => {
                    if let Err(e) = tx_interestevent.send(intereste_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                }
                Structs::BBO(bbo_d) => {
                    if let Err(e) = tx_bbo.send(bbo_d.clone()) {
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
                Structs::FullInterest(fullinterest_d) => {
                    if let Err(e) = tx_fullinterest.send(fullinterest_d.clone()) {
                        eprintln!("Error sending message through tx1: {:?}", e);
                    }
                }
                _ => {
                    // Handle unknown message types
                    eprintln!("Unknown message type: {:?}", msg);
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
            .route(&format!("/history_bbo/{}", market_name), web::post().to(history_bbo))
            .route(&format!("/history_tns/{}", market_name), web::post().to(history_tns))
            .route(&format!("/history_mbpevent/{}", market_name), web::post().to(history_mbpevent))
            .route(&format!("/history_volume/{}", market_name), web::post().to(history_volume))
            .route(&format!("/full_ob/{}", market_name), web::get().to(full_ob))
            .route(&format!("/full_interest/{}", market_name), web::get().to(full_interest))
            .route(&format!("/history_interestevent/{}", market_name), web::post().to(history_interestevent))

             // WebSocket routes
            .route(&format!("/ws/last_rt/{}",market_name), web::get().to(last_handler))
            .route(&format!("/ws/mbp_event_rt/{}",market_name), web::get().to(mbp_event_handler))
            .route(&format!("/ws/best_bid_offer_rt/{}",market_name), web::get().to(bbo_handler))
            .route(&format!("/ws/volume_rt/{}",market_name), web::get().to(volume_handler))
            .route(&format!("/ws/time_sale_rt/{}",market_name), web::get().to(tns_handler))
            .route(&format!("/ws/interest_event_rt/{}",market_name), web::get().to(interest_event_handler))
           
    })
    .bind(server_url)?
    .run()
    .await
}
