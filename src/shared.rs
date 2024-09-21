use dashmap::DashMap;
use crate::structs::*;
use std::sync::Arc;

pub type last_Connections = Arc<DashMap<String, actix_ws::Session>>;
pub type mbpevent_Connections = Arc<DashMap<String, actix_ws::Session>>;
pub type nbbo_Connections = Arc<DashMap<String, actix_ws::Session>>;
pub type tns_Connections = Arc<DashMap<String, actix_ws::Session>>;
pub type volume_Connections = Arc<DashMap<String, actix_ws::Session>>;