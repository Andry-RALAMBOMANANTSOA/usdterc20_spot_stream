use serde::{Serialize, Deserialize};
use std::{fmt,collections::BTreeMap};
use chrono::{DateTime, Utc};



#[derive(Debug, Clone, PartialEq,Serialize,Deserialize)]
 pub enum OrderSide {
     Buy,
     Sell,
     Unspecified,
}

impl fmt::Display for OrderSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OrderSide::Buy => write!(f, "Buy"),
            OrderSide::Sell => write!(f, "Sell"),
            OrderSide::Unspecified => write!(f, ""),
        }
    }
}


#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct NBBO {
   
    pub unix_time: i64,
    pub market:String,
    pub ask_price: Option<i32>,
    pub bid_price:Option<i32>,
    pub ask_size:Option<f32>,
    pub bid_size:Option<f32>,
}

#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct MBPData {
   
    pub mbp: BTreeMap<i32, f32>,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct FullOB {
    pub unix_time: i64,
    pub market:String,
    pub bid: MBPData,
    pub ask: MBPData,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct Volume {
   
    pub unix_time: i64,
    pub market:String,
    pub buy_volume:f32,
    pub sell_volume:f32,
    pub price:i32,
}

#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct MBPEvents {
    pub unix_time : i64,
    pub market:String,
    pub side : String,
    pub event_value:f32,
    pub event_price:i32,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct Last {
    pub unix_time:i64,
    pub market:String,
    pub price:i32,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct TimeSale {
    
    pub market: String,
    pub exchange:String,
    pub unix_time: i64,
    pub order_quantity: f32,
    pub order_side: OrderSide,
    pub price:i32,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct Number {
    
    pub number:u32,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct OHLCV {
    pub datetime:i64,
    pub market:String,
    pub open: i32,
    pub high: i32,
    pub low: i32,
    pub close: i32,
    pub buy_volume: f32,
    pub sell_volume: f32,
    pub cumulative_volume: f32,
    pub total_volume: f32,
}

#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct VP {
    pub datetime:i64,
    pub market:String,
    pub volume_points: BTreeMap<i32, f32>,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct LastTime {
    pub last_time:i64,
}

#[derive(Serialize, Deserialize, Debug,Clone)]
pub enum Structs {
    FullOB(FullOB),
    NBBO(NBBO),
    TimeSale(TimeSale),
    Last(Last),
    Volume(Volume),
    MBPEvents(MBPEvents),
   
}

