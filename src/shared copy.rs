use dashmap::DashMap;
use std::sync::Arc;

pub type LastSConnections = Arc<DashMap<String, actix_ws::Session>>;
pub type MbpeventSConnections = Arc<DashMap<String, actix_ws::Session>>;
pub type NbboSConnections = Arc<DashMap<String, actix_ws::Session>>;
pub type TnsSConnections = Arc<DashMap<String, actix_ws::Session>>;
pub type VolumeSConnections = Arc<DashMap<String, actix_ws::Session>>;

pub type OHLC1MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC5MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC15MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC30MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC1HB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC4HB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC1DB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC1WB = Arc<DashMap<String, actix_ws::Session>>;
pub type OHLC1MB = Arc<DashMap<String, actix_ws::Session>>;

pub type VP1MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP5MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP15MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP30MINB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP1HB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP4HB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP1DB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP1WB = Arc<DashMap<String, actix_ws::Session>>;
pub type VP1MB = Arc<DashMap<String, actix_ws::Session>>;
