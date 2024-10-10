use dashmap::DashMap;
use std::sync::Arc;

#[derive(Eq, Hash, PartialEq,Clone)]
pub enum ConnectionType {
    Last,
    MbpEvent,
    Nbbo,
    Tns,
    Volume,
    InterestEvent,
   
}

pub type WsConnections = Arc<DashMap<String, actix_ws::Session>>;
pub type ConnectionTypeMap = Arc<DashMap<ConnectionType, Vec<String>>>;

