use actix_web::cookie::time::Time;
use actix_web::{rt::time, web,HttpRequest, HttpResponse, Responder};

use serde_json::json;
use mongodb::{Database,bson::doc,bson,Collection};
use mongodb::bson::DateTime as BsonDateTime;
use shared_structs::*;
use tokio::net::TcpStream;

use tokio::sync::mpsc;
use std::fs::File;
use std::io::Write;
//use futures_util::StreamExt;
use tokio::sync::Mutex;
//use crate::structs_no::*;
use crate::function::*;
use rmp_serde::{from_slice, to_vec};


use rand::Rng;
use chrono::{DateTime, Utc, SecondsFormat,Duration,NaiveDateTime,Local,TimeZone};
use chrono::format::strftime::StrftimeItems;
use std::env;

pub async fn history_last(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_h_last = match env::var("COLL_H_LAST") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<Last>(&db, &coll_h_last, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn history_bbo(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_h_bbo = match env::var("COLL_H_BBO") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<BBO>(&db, &coll_h_bbo, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn history_tns(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_h_tns = match env::var("COLL_H_TNS") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<TimeSale>(&db, &coll_h_tns, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
    
   
}
pub async fn history_mbpevent(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_h_mbp_event = match env::var("COLL_H_MBP_EVENT") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<MBPEvents>(&db, &coll_h_mbp_event, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn history_interestevent(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_h_interest_event = match env::var("COLL_H_INTEREST_EVENT") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<InterestEvents>(&db, &coll_h_interest_event, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn history_volume(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_h_volume = match env::var("COLL_H_VOLUME") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<Volume>(&db, &coll_h_volume, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn full_ob(db: web::Data<Database>)-> impl Responder {

    let coll_full_ob = match env::var("COLL_FULL_OB") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_one_document::<FullOB>(&db, &coll_full_ob).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn full_interest(db: web::Data<Database>)-> impl Responder {

    let coll_full_interest = match env::var("COLL_FULL_INTEREST") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_one_document::<FullOB>(&db, &coll_full_interest).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn ohlcv_1h(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_1h_ohlcv = match env::var("COLL_1H_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_1h_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
}
pub async fn vp_1h(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_1h_vp = match env::var("COLL_1H_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<VP>(&db, &coll_1h_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn ohlcv_1j(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_1j_ohlcv = match env::var("COLL_1J_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_1j_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn vp_1j(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_1j_vp = match env::var("COLL_1J_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };

    match fetch_number_documents::<VP>(&db, &coll_1j_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
    
   
}
pub async fn ohlcv_1m(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_1m_ohlcv = match env::var("COLL_1M_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_1m_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn vp_1m(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_1m_vp = match env::var("COLL_1M_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<VP>(&db, &coll_1m_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn ohlcv_1min(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_1min_ohlcv = match env::var("COLL_1MIN_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_1min_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn vp_1min(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder{

    let coll_1min_vp = match env::var("COLL_1MIN_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<VP>(&db, &coll_1min_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn ohlcv_15min(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {
   
    let coll_15min_ohlcv = match env::var("COLL_15MIN_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_15min_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
}
pub async fn vp_15min(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_15min_vp = match env::var("COLL_15MIN_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<VP>(&db, &coll_15min_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn ohlcv_30min(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_30min_ohlcv = match env::var("COLL_30MIN_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_30min_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
}
pub async fn vp_30min(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_30min_vp = match env::var("COLL_30MIN_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<VP>(&db, &coll_30min_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn ohlcv_4h(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_4h_ohlcv = match env::var("COLL_4H_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_4h_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn vp_4h(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{
   
    let coll_4h_vp = match env::var("COLL_4H_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<VP>(&db, &coll_4h_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
}
pub async fn ohlcv_5min(data: web::Json<Number>,db: web::Data<Database>)-> impl Responder {

    let coll_5min_ohlcv = match env::var("COLL_5MIN_OHLCV") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<OHLCV>(&db, &coll_5min_ohlcv, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}
pub async fn vp_5min(data: web::Json<Number>,db: web::Data<Database>) -> impl Responder{

    let coll_5min_vp = match env::var("COLL_5MIN_VP") {
        Ok(name) => name,
        Err(err) => {
            eprintln!("COLLECTION_NAME_SENSITIVE_ERROR: {}", err);
            return HttpResponse::InternalServerError()
            .json(json!({
                "Error": "Internal Server Error",
               
            }));
        }
    };
    match fetch_number_documents::<VP>(&db, &coll_5min_vp, data.number).await {
        Ok(documents) => HttpResponse::Ok().json(json!({
            "success": true,
            "data": documents,  // Return the documents as JSON
        })),
        Err(err) => {
            eprintln!("Error fetching documents: {}", err);
            HttpResponse::InternalServerError().json(json!({
                "success": false,
                "error": "Failed to fetch documents",
            }))
        }
    }
   
}