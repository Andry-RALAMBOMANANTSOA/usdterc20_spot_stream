use serde::{Serialize, Deserialize};
use std::{fmt,collections::BTreeMap};
use chrono::{DateTime, Utc};



#[derive(Debug, Clone, PartialEq,Serialize,Deserialize)]
 pub enum OrderSide {
     Long,
     Short,
     Unspecified,
}

impl fmt::Display for OrderSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OrderSide::Long => write!(f, "Long"),
            OrderSide::Short => write!(f, "Short"),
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
    pub ask_size:Option<i32>,
    pub bid_size:Option<i32>,
}

#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct MBPData {
   
    pub mbp: BTreeMap<i32, i32>,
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
    pub buy_volume:i32,
    pub sell_volume:i32,
    pub price:i32,
}

#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct MBPEvents {
    pub unix_time : i64,
    pub market:String,
    pub side : String,
    pub event_value:i32,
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
    pub order_quantity: i32,
    pub order_side: OrderSide,
    pub price:i32,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct Number {
    
    pub number:u32,
}
#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct OHLCV {
    pub state:String, //progessiong, completed
    pub datetime:i64,
    pub timeframe:String,
    pub market:String,
    pub open: i32,
    pub high: i32,
    pub low: i32,
    pub close: i32,
    pub buy_volume: i32,
    pub sell_volume: i32,
    pub differential_volume: i32,
    pub total_volume: i32,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct VolumeData {
    pub buy_volume: i32,
    pub sell_volume: i32,
    pub differential_volume: i32, // buy_volume - sell_volume
}

#[derive(Debug, Deserialize, Serialize,Clone)]
pub struct VP {
    pub state:String, //progessiong, completed
    pub datetime:i64,
    pub timeframe:String,
    pub market:String,
    pub volume_points: BTreeMap<i32, VolumeData>, // i32 is the price point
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

impl VolumeData {
    pub fn new(buy_volume: i32, sell_volume: i32) -> Self {
        Self {
            buy_volume,
            sell_volume,
            differential_volume: buy_volume - sell_volume,
        }
    }

    pub fn update(&mut self, buy_volume: i32, sell_volume: i32) {
        self.buy_volume += buy_volume;
        self.sell_volume += sell_volume;
        self.differential_volume = self.buy_volume - self.sell_volume;
    }
}
