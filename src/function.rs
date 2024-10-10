use shared_memory::*;
use std::fs::File;
use std::io::BufReader;
use serde_json::from_reader;
use std::fs;
use std::path::Path;
//use crate::structs_no::*;
use shared_structs::*;
use std::sync::atomic::{AtomicBool, Ordering};
use mongodb::{bson::doc, Database,bson, error::Result as MongoResult,Cursor};
use mongodb::bson::Document;
use mongodb::bson::Bson;
use mongodb::results::UpdateResult;
use mongodb::error::Error;
use mongodb::bson::DateTime as BsonDateTime;
use chrono::{DateTime, Utc,SecondsFormat};
use serde::{Deserialize, Serialize};
use serde::de::DeserializeOwned;
use std::fmt::Debug;
use futures::stream::StreamExt;
use mongodb::options::FindOptions;
use crate::shared::*;
use dashmap::DashMap;

pub fn ocsm(segment: &str) -> Result<Shmem, ShmemError> {
    match ShmemConf::new().os_id(segment).open() {
        Ok(v) => Ok(v),
        Err(e) => {
            match ShmemConf::new().size(1_048_576).os_id(segment).create() {
                Ok(v) => Ok(v),
                Err(e) => Err(e),
            }
        }
    }
}
pub fn smproc(my_shmem: &Shmem) -> (&AtomicBool, &AtomicBool, &[u8]) {
    // Get the buffer from shared memory
    let buf: &[u8] = unsafe { my_shmem.as_slice() };

    // Use the first byte as a flag. 1 means data is written, 0 means data is read
    let data_written_flag = unsafe { &*(buf.as_ptr() as *const AtomicBool) };
    let ok_flag = unsafe { &*(buf.as_ptr().offset(1) as *const AtomicBool) };
    let data_buf = &buf[2..];

    (data_written_flag, ok_flag, data_buf)
}

pub fn wait_data(data_written_flag: &AtomicBool) {
    while !data_written_flag.load(Ordering::Relaxed) {
        // Spin-wait until the writer has written data
    }
}

pub fn resetdata_sendok(data_written_flag: &AtomicBool, ok_flag: &AtomicBool) {
    data_written_flag.store(false, Ordering::Relaxed);
    ok_flag.store(true, Ordering::Relaxed);
}

pub fn data_isavailable(data_written_flag: &AtomicBool) {
    data_written_flag.store(true, Ordering::Relaxed);
}

pub fn waitok_resetok(ok_flag: &AtomicBool) {
    while !ok_flag.load(Ordering::Relaxed) {
        // Spin-wait
    }
    ok_flag.store(false, Ordering::Relaxed);
}

pub async fn insert_document_collection<T>(
    db: &Database,
    collection_name: &str,
    item: &T,
) -> Result<(), Error>
where
    T: Serialize,
{
    let collection: mongodb::Collection<Document> = db.collection(collection_name);
    let doc = bson::to_document(item)?;

    collection.insert_one(doc).await?;
    Ok(())
}
pub async fn overwrite_document<T>(
    db: &Database,
    collection_name: &str,
    item: &T,
) -> Result<(), String>
where
    T: Serialize + DeserializeOwned + Unpin + Send + Sync + Debug,
{
    let collection: mongodb::Collection<Document> = db.collection(collection_name);
    
    // Check if the collection already has one document
    let existing_doc = collection
        .find_one(doc! {})
        .await
        .map_err(|err| format!("Failed to query the database: {}", err))?;

    let doc = bson::to_document(item)
        .map_err(|err| format!("Failed to serialize item: {}", err))?;

    // If a document exists, overwrite it, otherwise insert a new document
    if existing_doc.is_some() {
        // Replace the existing document
        collection
            .replace_one(doc! {}, doc) // {} filter matches any document
            .await
            .map_err(|err| format!("Failed to replace the document: {}", err))?;
    } else {
        // Insert a new document if none exists
        collection
            .insert_one(doc)
            .await
            .map_err(|err| format!("Failed to insert a new document: {}", err))?;
    }

    Ok(())
}
pub async fn fetch_all_documents<T>(
    db: &Database,
    collection_name: &str,
) -> Result<Vec<T>, String>
where
    T: DeserializeOwned + Unpin + Debug + Send + Sync,
{
    let collection = db.collection::<T>(collection_name);

    let cursor = collection
        .find(doc! {})
        .await
        .map_err(|err| format!("Failed to query the database: {}", err))?;

    let mut documents = Vec::new();
    let mut cursor_stream = cursor;

    while let Some(result) = cursor_stream.next().await {
        match result {
            Ok(doc) => {
                // Debug print to check what the document looks like
               // println!("Fetched document: {:?}", doc);
                documents.push(doc);
            },
            Err(err) => return Err(format!("Error fetching document: {}", err)),
        }
    }

    Ok(documents)
}
pub async fn fetch_number_documents<T>(
    db: &Database,
    collection_name: &str,
    number:u32,
) -> Result<Vec<T>, String>
where
    T: DeserializeOwned + Unpin + Debug + Send + Sync,
{
    let collection = db.collection::<T>(collection_name);

    // Sort by unix_time in descending order and limit to 1000 documents
    let pipeline = vec![
        doc! { "$sort": { "unix_time": -1 } }, // Sort by unix_time in descending order
        doc! { "$limit": number } // Limit to 1000 documents
    ];

    // Query the collection without a filter (i.e., fetch all documents)
    let cursor= collection
        .aggregate(pipeline) // Pass the aggregation pipeline
        .await
        .map_err(|err| format!("Failed to query the database: {}", err))?;

    let mut documents = Vec::new();
    let mut cursor_stream = cursor;

    // Iterate through the results and collect them into the Vec
    while let Some(result) = cursor_stream.next().await {
        match result {
            Ok(doc) => {
                match bson::from_document::<T>(doc) {
                    Ok(deserialized) => documents.push(deserialized),
                    Err(err) => return Err(format!("Failed to deserialize document: {}", err)),
                }
            },
            Err(err) => return Err(format!("Error fetching document: {}", err)),
        }
    }

    Ok(documents)
}

pub async fn fetch_one_document<T>(
    db: &Database,
    collection_name: &str,
) -> Result<Option<T>, String>
where
    T: DeserializeOwned + Unpin + Debug + Send + Sync,
{
    let collection = db.collection::<T>(collection_name);

    let document = collection
        .find_one(doc! {})
        .await
        .map_err(|err| format!("Failed to query the database: {}", err))?;

    Ok(document)
}

pub async fn fetch_documents_after_last_time<T>(
    db: &Database,
    collection_name: &str,
    last_time: i64,
) -> Result<Option<Vec<T>>, String>
where
    T: DeserializeOwned + Unpin + Debug + Send + Sync,
{
    let collection = db.collection::<T>(collection_name);

    // Create a filter to find documents with unix_time greater than last_time
    let filter = doc! { "unix_time": { "$gt": last_time } };

    // Query the collection with the specified filter
    let cursor = match collection.find(filter).await {
        Ok(cursor) => cursor,
        Err(err) => return Err(format!("Failed to query the database: {}", err)),
    };

    let mut documents = Vec::new();
    let mut cursor_stream = cursor;

    // Iterate through the results and collect them into the Vec
    while let Some(result) = cursor_stream.next().await {
        match result {
            Ok(doc) => documents.push(doc),
            Err(err) => return Err(format!("Error fetching document: {}", err)),
        }
    }

    if documents.is_empty() {
        Ok(None) // Return None if no documents were found
    } else {
        Ok(Some(documents)) // Return the documents inside Some
    }
}

pub async fn fetch_documents_exact_last_time<T>(
    db: &Database,
    collection_name: &str,
    last_time: i64,
) -> Result<Option<T>, String>
where
    T: DeserializeOwned + Unpin + Debug + Send + Sync,
{
    let collection = db.collection::<T>(collection_name);

    // Create a filter to find the document with unix_time exactly equal to last_time
    let filter = doc! { "unix_time": last_time };

    // Query the collection for a single document with the specified filter
    match collection.find_one(filter).await {
        Ok(Some(doc)) => Ok(Some(doc)),  // Return the document if found
        Ok(None) => Ok(None),            // No document found, return None
        Err(err) => Err(format!("Failed to query the database: {}", err)),  // Handle any errors
    }
}

pub async fn broadcast_ohlcv_data(
    json_ohlcv_data: String,
    connection_type: &ConnectionType,
    ws_connections_t: &DashMap<String, actix_ws::Session>,
    connection_type_map_t: &DashMap<ConnectionType, Vec<String>>,
) {
    if let Some(session_ids) = connection_type_map_t.get(connection_type) {
        for session_id in session_ids.value().iter() {
            if let Some(mut session) = ws_connections_t.get_mut(session_id) {
                if let Err(e) = session.value_mut().text(json_ohlcv_data.clone()).await {
                    eprintln!("Failed to send OHLCV message to session {}: {:?}", session_id, e);
                }
            }
        }
    }
}
pub async fn broadcast_vp_data(
    json_vp_data: String,
    connection_type: &ConnectionType,
    ws_connections_t: &DashMap<String, actix_ws::Session>,
    connection_type_map_t: &DashMap<ConnectionType, Vec<String>>,
) {
    if let Some(session_ids) = connection_type_map_t.get(connection_type) {
        for session_id in session_ids.value().iter() {
            if let Some(mut session) = ws_connections_t.get_mut(session_id) {
                if let Err(e) = session.value_mut().text(json_vp_data.clone()).await {
                    eprintln!("Failed to send VP message to session {}: {:?}", session_id, e);
                }
            }
        }
    }
}