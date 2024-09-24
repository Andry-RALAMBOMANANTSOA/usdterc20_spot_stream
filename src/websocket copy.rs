use actix_web::{web, HttpRequest, HttpResponse, Error};
use actix_ws::{handle, AggregatedMessage, Session};
use futures_util::StreamExt as _;
use std::sync::Arc;
use dashmap::DashMap;
use tokio::time::{interval, Duration, Instant};

use crate::shared::*; // Assuming shared types and functions are defined here

// Define the type for WebSocket connections
pub type WsConnections = Arc<DashMap<String, actix_ws::Session>>;

// Enum to differentiate connection types
enum ConnectionType {
    Last,
    MbpEvent,
    Nbbo,
    Tns,
    Volume,
    Ohlc1min,
    Ohlc5min,
    Ohlc15min,
    Ohlc30min,
    Ohlc1h,
    Ohlc4h,
    Ohlc1d,
    Ohlc1w,
    Ohlc1m,
    Vp1min,
    Vp5min,
    Vp15min,
    Vp30min,
    Vp1h,
    Vp4h,
    Vp1d,
    Vp1w,
    Vp1m,
}

// WebSocket Connection Handler
pub struct LastConnection {
    connection_type: ConnectionType,
    last_connections:LastSConnections,
}
pub struct MbpEventConnection {
    connection_type: ConnectionType,
    mbpevent_connections:MbpeventSConnections,
}
pub struct NbboConnection {
    connection_type: ConnectionType,
    nbbo_connections:NbboSConnections,
}
pub struct TnsConnection {
    connection_type: ConnectionType,
    tns_connections:TnsSConnections,
}
pub struct VolumeConnection {
    connection_type: ConnectionType,
    volume_connections:VolumeSConnections,
}
// OHLC Connections
pub struct Ohlc1MinConnection {
    connection_type: ConnectionType,
    ohlc_1min_connections: OHLC1MINB,
}

pub struct Ohlc5MinConnection {
    connection_type: ConnectionType,
    ohlc_5min_connections: OHLC5MINB,
}

pub struct Ohlc15MinConnection {
    connection_type: ConnectionType,
    ohlc_15min_connections: OHLC15MINB,
}

pub struct Ohlc30MinConnection {
    connection_type: ConnectionType,
    ohlc_30min_connections: OHLC30MINB,
}

pub struct Ohlc1HConnection {
    connection_type: ConnectionType,
    ohlc_1h_connections: OHLC1HB,
}

pub struct Ohlc4HConnection {
    connection_type: ConnectionType,
    ohlc_4h_connections: OHLC4HB,
}

pub struct Ohlc1DConnection {
    connection_type: ConnectionType,
    ohlc_1d_connections: OHLC1DB,
}

pub struct Ohlc1WConnection {
    connection_type: ConnectionType,
    ohlc_1w_connections: OHLC1WB,
}

pub struct Ohlc1MConnection {
    connection_type: ConnectionType,
    ohlc_1m_connections: OHLC1MB,
}

// VP Connections (Volume Profile)
pub struct Vp1MinConnection {
    connection_type: ConnectionType,
    vp_1min_connections: VP1MINB,
}

pub struct Vp5MinConnection {
    connection_type: ConnectionType,
    vp_5min_connections: VP5MINB,
}

pub struct Vp15MinConnection {
    connection_type: ConnectionType,
    vp_15min_connections: VP15MINB,
}

pub struct Vp30MinConnection {
    connection_type: ConnectionType,
    vp_30min_connections: VP30MINB,
}

pub struct Vp1HConnection {
    connection_type: ConnectionType,
    vp_1h_connections: VP1HB,
}

pub struct Vp4HConnection {
    connection_type: ConnectionType,
    vp_4h_connections: VP4HB,
}

pub struct Vp1DConnection {
    connection_type: ConnectionType,
    vp_1d_connections: VP1DB,
}

pub struct Vp1WConnection {
    connection_type: ConnectionType,
    vp_1w_connections: VP1WB,
}

pub struct Vp1MConnection {
    connection_type: ConnectionType,
    vp_1m_connections: VP1MB,
}

impl LastConnection {
    async fn handle_ws_last(
        self,
        mut session: actix_ws::Session,
        mut stream: impl futures_util::Stream<Item = Result<AggregatedMessage, actix_ws::ProtocolError>> + Unpin,
        
    ) {
        // Generate a unique ID for each WebSocket connection
        let session_id = uuid::Uuid::new_v4().to_string();

        // Store connection without a user ID
        self.last_connections.insert(session_id.clone(), session.clone());

        // Create a ticker that ticks every minute
        let mut ticker = interval(Duration::from_secs(60));
        let mut last_ping = Instant::now();  // Record the last time a ping was received

        // Handle incoming messages
        loop {
            tokio::select! {
                // Handle WebSocket messages
                Some(msg) = stream.next() => {
                    match msg {
                        Ok(AggregatedMessage::Text(text)) => {
                            println!("Received from client: {}", text);
                            
                            // Handle ping message from the client
                            if text == r#"{"type":"ping"}"# {
                                last_ping = Instant::now();  // Update last ping time
                                session.text(r#"{"type":"pong"}"#).await.unwrap();
                              } else if text == r#"{"type":"close"}"# {
                                // Handle close message from the client
                                println!("Client requested connection close.");
                                self.last_connections.remove(&session_id);
                                    // Use a scoped lock to remove the session_id from ws_connections
                                    
                                break;
                            } else {
                                session.text(text).await.unwrap();
                            }
                        }
                        Ok(AggregatedMessage::Binary(bin)) => {
                            println!("Received binary from client");
                            session.binary(bin).await.unwrap();
                        }
                        Ok(AggregatedMessage::Ping(msg)) => {
                            println!("Received ping from client");
                            last_ping = Instant::now();  // Update last ping time
                            session.pong(&msg).await.unwrap();
                        }
                        Ok(_) => {}
                        Err(err) => {
                            println!("WebSocket error: {:?}", err);
                            break;
                        }
                    }
                },

                // Check if 5 minutes have passed without receiving a ping
                _ = ticker.tick() => {
                    if last_ping.elapsed() > Duration::from_secs(60) {  // 5 minutes
                        println!("No ping received from client for 5 minutes, closing connection.");
                        self.last_connections.remove(&session_id);
                        break;
                    }
                },
            }
        }

        self.last_connections.remove(&session_id);
    } 
    
    }

    impl MbpEventConnection {
        async fn handle_ws_mbpevent(
            self,
            mut session: actix_ws::Session,
            mut stream: impl futures_util::Stream<Item = Result<AggregatedMessage, actix_ws::ProtocolError>> + Unpin,
            
        ) {
            // Generate a unique ID for each WebSocket connection
            let session_id = uuid::Uuid::new_v4().to_string();
    
            // Store connection without a user ID
            self.mbpevent_connections.insert(session_id.clone(), session.clone());
    
            // Create a ticker that ticks every minute
            let mut ticker = interval(Duration::from_secs(60));
            let mut last_ping = Instant::now();  // Record the last time a ping was received
    
            // Handle incoming messages
            loop {
                tokio::select! {
                    // Handle WebSocket messages
                    Some(msg) = stream.next() => {
                        match msg {
                            Ok(AggregatedMessage::Text(text)) => {
                                println!("Received from client: {}", text);
                                
                                // Handle ping message from the client
                                if text == r#"{"type":"ping"}"# {
                                    last_ping = Instant::now();  // Update last ping time
                                    session.text(r#"{"type":"pong"}"#).await.unwrap();
                                  } else if text == r#"{"type":"close"}"# {
                                    // Handle close message from the client
                                    println!("Client requested connection close.");
                                    self.mbpevent_connections.remove(&session_id);
                                        // Use a scoped lock to remove the session_id from ws_connections
                                        
                                    break;
                                } else {
                                    session.text(text).await.unwrap();
                                }
                            }
                            Ok(AggregatedMessage::Binary(bin)) => {
                                println!("Received binary from client");
                                session.binary(bin).await.unwrap();
                            }
                            Ok(AggregatedMessage::Ping(msg)) => {
                                println!("Received ping from client");
                                last_ping = Instant::now();  // Update last ping time
                                session.pong(&msg).await.unwrap();
                            }
                            Ok(_) => {}
                            Err(err) => {
                                println!("WebSocket error: {:?}", err);
                                break;
                            }
                        }
                    },
    
                    // Check if 5 minutes have passed without receiving a ping
                    _ = ticker.tick() => {
                        if last_ping.elapsed() > Duration::from_secs(60) {  // 5 minutes
                            println!("No ping received from client for 5 minutes, closing connection.");
                            self.mbpevent_connections.remove(&session_id);
                            break;
                        }
                    },
                }
            }
    
            self.mbpevent_connections.remove(&session_id);
        } 
        
        }

        impl NbboConnection {
            async fn handle_ws_nbbo(
                self,
                mut session: actix_ws::Session,
                mut stream: impl futures_util::Stream<Item = Result<AggregatedMessage, actix_ws::ProtocolError>> + Unpin,
                
            ) {
                // Generate a unique ID for each WebSocket connection
                let session_id = uuid::Uuid::new_v4().to_string();
        
                // Store connection without a user ID
                self.nbbo_connections.insert(session_id.clone(), session.clone());
        
                // Create a ticker that ticks every minute
                let mut ticker = interval(Duration::from_secs(60));
                let mut last_ping = Instant::now();  // Record the last time a ping was received
        
                // Handle incoming messages
                loop {
                    tokio::select! {
                        // Handle WebSocket messages
                        Some(msg) = stream.next() => {
                            match msg {
                                Ok(AggregatedMessage::Text(text)) => {
                                    println!("Received from client: {}", text);
                                    
                                    // Handle ping message from the client
                                    if text == r#"{"type":"ping"}"# {
                                        last_ping = Instant::now();  // Update last ping time
                                        session.text(r#"{"type":"pong"}"#).await.unwrap();
                                      } else if text == r#"{"type":"close"}"# {
                                        // Handle close message from the client
                                        println!("Client requested connection close.");
                                        self.nbbo_connections.remove(&session_id);
                                            // Use a scoped lock to remove the session_id from ws_connections
                                            
                                        break;
                                    } else {
                                        session.text(text).await.unwrap();
                                    }
                                }
                                Ok(AggregatedMessage::Binary(bin)) => {
                                    println!("Received binary from client");
                                    session.binary(bin).await.unwrap();
                                }
                                Ok(AggregatedMessage::Ping(msg)) => {
                                    println!("Received ping from client");
                                    last_ping = Instant::now();  // Update last ping time
                                    session.pong(&msg).await.unwrap();
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    println!("WebSocket error: {:?}", err);
                                    break;
                                }
                            }
                        },
        
                        // Check if 5 minutes have passed without receiving a ping
                        _ = ticker.tick() => {
                            if last_ping.elapsed() > Duration::from_secs(60) {  // 5 minutes
                                println!("No ping received from client for 5 minutes, closing connection.");
                                self.nbbo_connections.remove(&session_id);
                                break;
                            }
                        },
                    }
                }
        
                self.nbbo_connections.remove(&session_id);
            } 
            
            }

            impl TnsConnection {
                async fn handle_ws_tns(
                    self,
                    mut session: actix_ws::Session,
                    mut stream: impl futures_util::Stream<Item = Result<AggregatedMessage, actix_ws::ProtocolError>> + Unpin,
                    
                ) {
                    // Generate a unique ID for each WebSocket connection
                    let session_id = uuid::Uuid::new_v4().to_string();
            
                    // Store connection without a user ID
                    self.tns_connections.insert(session_id.clone(), session.clone());
            
                    // Create a ticker that ticks every minute
                    let mut ticker = interval(Duration::from_secs(60));
                    let mut last_ping = Instant::now();  // Record the last time a ping was received
            
                    // Handle incoming messages
                    loop {
                        tokio::select! {
                            // Handle WebSocket messages
                            Some(msg) = stream.next() => {
                                match msg {
                                    Ok(AggregatedMessage::Text(text)) => {
                                        println!("Received from client: {}", text);
                                        
                                        // Handle ping message from the client
                                        if text == r#"{"type":"ping"}"# {
                                            last_ping = Instant::now();  // Update last ping time
                                            session.text(r#"{"type":"pong"}"#).await.unwrap();
                                          } else if text == r#"{"type":"close"}"# {
                                            // Handle close message from the client
                                            println!("Client requested connection close.");
                                            self.tns_connections.remove(&session_id);
                                                // Use a scoped lock to remove the session_id from ws_connections
                                                
                                            break;
                                        } else {
                                            session.text(text).await.unwrap();
                                        }
                                    }
                                    Ok(AggregatedMessage::Binary(bin)) => {
                                        println!("Received binary from client");
                                        session.binary(bin).await.unwrap();
                                    }
                                    Ok(AggregatedMessage::Ping(msg)) => {
                                        println!("Received ping from client");
                                        last_ping = Instant::now();  // Update last ping time
                                        session.pong(&msg).await.unwrap();
                                    }
                                    Ok(_) => {}
                                    Err(err) => {
                                        println!("WebSocket error: {:?}", err);
                                        break;
                                    }
                                }
                            },
            
                            // Check if 5 minutes have passed without receiving a ping
                            _ = ticker.tick() => {
                                if last_ping.elapsed() > Duration::from_secs(60) {  // 5 minutes
                                    println!("No ping received from client for 5 minutes, closing connection.");
                                    self.tns_connections.remove(&session_id);
                                    break;
                                }
                            },
                        }
                    }
            
                    self.tns_connections.remove(&session_id);
                } 
                
                }

                impl VolumeConnection {
                    async fn handle_ws_volume(
                        self,
                        mut session: actix_ws::Session,
                        mut stream: impl futures_util::Stream<Item = Result<AggregatedMessage, actix_ws::ProtocolError>> + Unpin,
                        
                    ) {
                        // Generate a unique ID for each WebSocket connection
                        let session_id = uuid::Uuid::new_v4().to_string();
                
                        // Store connection without a user ID
                        self.volume_connections.insert(session_id.clone(), session.clone());
                
                        // Create a ticker that ticks every minute
                        let mut ticker = interval(Duration::from_secs(60));
                        let mut last_ping = Instant::now();  // Record the last time a ping was received
                
                        // Handle incoming messages
                        loop {
                            tokio::select! {
                                // Handle WebSocket messages
                                Some(msg) = stream.next() => {
                                    match msg {
                                        Ok(AggregatedMessage::Text(text)) => {
                                            println!("Received from client: {}", text);
                                            
                                            // Handle ping message from the client
                                            if text == r#"{"type":"ping"}"# {
                                                last_ping = Instant::now();  // Update last ping time
                                                session.text(r#"{"type":"pong"}"#).await.unwrap();
                                              } else if text == r#"{"type":"close"}"# {
                                                // Handle close message from the client
                                                println!("Client requested connection close.");
                                                self.volume_connections.remove(&session_id);
                                                    // Use a scoped lock to remove the session_id from ws_connections
                                                    
                                                break;
                                            } else {
                                                session.text(text).await.unwrap();
                                            }
                                        }
                                        Ok(AggregatedMessage::Binary(bin)) => {
                                            println!("Received binary from client");
                                            session.binary(bin).await.unwrap();
                                        }
                                        Ok(AggregatedMessage::Ping(msg)) => {
                                            println!("Received ping from client");
                                            last_ping = Instant::now();  // Update last ping time
                                            session.pong(&msg).await.unwrap();
                                        }
                                        Ok(_) => {}
                                        Err(err) => {
                                            println!("WebSocket error: {:?}", err);
                                            break;
                                        }
                                    }
                                },
                
                                // Check if 5 minutes have passed without receiving a ping
                                _ = ticker.tick() => {
                                    if last_ping.elapsed() > Duration::from_secs(60) {  // 5 minutes
                                        println!("No ping received from client for 5 minutes, closing connection.");
                                        self.volume_connections.remove(&session_id);
                                        break;
                                    }
                                },
                            }
                        }
                
                        self.volume_connections.remove(&session_id);
                    } 
                    
                    }

                    impl Ohlc1MinConnection {
                        async fn handle_ws(
                            self,
                            mut session: actix_ws::Session,
                            mut stream: impl futures_util::Stream<Item = Result<AggregatedMessage, actix_ws::ProtocolError>> + Unpin,
                            
                        ) {
                            // Generate a unique ID for each WebSocket connection
                            let session_id = uuid::Uuid::new_v4().to_string();
                    
                            // Store connection without a user ID
                            self.ohlc_1min_connections.insert(session_id.clone(), session.clone());
                    
                            // Create a ticker that ticks every minute
                            let mut ticker = interval(Duration::from_secs(60));
                            let mut last_ping = Instant::now();  // Record the last time a ping was received
                    
                            // Handle incoming messages
                            loop {
                                tokio::select! {
                                    // Handle WebSocket messages
                                    Some(msg) = stream.next() => {
                                        match msg {
                                            Ok(AggregatedMessage::Text(text)) => {
                                                println!("Received from client: {}", text);
                                                
                                                // Handle ping message from the client
                                                if text == r#"{"type":"ping"}"# {
                                                    last_ping = Instant::now();  // Update last ping time
                                                    session.text(r#"{"type":"pong"}"#).await.unwrap();
                                                  } else if text == r#"{"type":"close"}"# {
                                                    // Handle close message from the client
                                                    println!("Client requested connection close.");
                                                    self.ohlc_1min_connections.remove(&session_id);
                                                        // Use a scoped lock to remove the session_id from ws_connections
                                                        
                                                    break;
                                                } else {
                                                    session.text(text).await.unwrap();
                                                }
                                            }
                                            Ok(AggregatedMessage::Binary(bin)) => {
                                                println!("Received binary from client");
                                                session.binary(bin).await.unwrap();
                                            }
                                            Ok(AggregatedMessage::Ping(msg)) => {
                                                println!("Received ping from client");
                                                last_ping = Instant::now();  // Update last ping time
                                                session.pong(&msg).await.unwrap();
                                            }
                                            Ok(_) => {}
                                            Err(err) => {
                                                println!("WebSocket error: {:?}", err);
                                                break;
                                            }
                                        }
                                    },
                    
                                    // Check if 5 minutes have passed without receiving a ping
                                    _ = ticker.tick() => {
                                        if last_ping.elapsed() > Duration::from_secs(60) {  // 5 minutes
                                            println!("No ping received from client for 5 minutes, closing connection.");
                                            self.ohlc_1min_connections.remove(&session_id);
                                            break;
                                        }
                                    },
                                }
                            }
                    
                            self.ohlc_1min_connections.remove(&session_id);
                        } 
                        
                        }

// Handler for last price updates WebSocket
pub async fn last_handler(
    req: HttpRequest,
    stream: web::Payload,
    last_connections: web::Data<LastSConnections>,
) -> Result<HttpResponse, Error> {
    let (res, session, stream) = handle(&req, stream)?;
    let aggregated_stream = stream.aggregate_continuations().max_continuation_size(2_usize.pow(20));

    let ws = LastConnection {
        connection_type: ConnectionType::Last,
        last_connections: last_connections.get_ref().clone(),
       
    };

    actix_web::rt::spawn(ws.handle_ws_last(session, aggregated_stream));
    Ok(res)
}

// Handler for MBP event WebSocket
pub async fn mbp_event_handler(req: HttpRequest, stream: web::Payload, mbpevent_connections: web::Data<MbpeventSConnections>) -> Result<HttpResponse, Error> {
    let (res, session, stream) = handle(&req, stream)?;
    let aggregated_stream = stream.aggregate_continuations().max_continuation_size(2_usize.pow(20));

    let ws = MbpEventConnection {
        connection_type: ConnectionType::MbpEvent,
       mbpevent_connections: mbpevent_connections.get_ref().clone(),
    };

    actix_web::rt::spawn(ws.handle_ws_mbpevent(session, aggregated_stream));
    Ok(res)
}

// Handler for NBBO WebSocket
pub async fn nbbo_handler(req: HttpRequest, stream: web::Payload, nbbo_connections: web::Data<NbboSConnections>) -> Result<HttpResponse, Error> {
    let (res, session, stream) = handle(&req, stream)?;
    let aggregated_stream = stream.aggregate_continuations().max_continuation_size(2_usize.pow(20));

    let ws = NbboConnection {
        connection_type: ConnectionType::Nbbo,
        nbbo_connections: nbbo_connections.get_ref().clone(),
    };

    actix_web::rt::spawn(ws.handle_ws_nbbo(session, aggregated_stream));
    Ok(res)
}

// Handler for TNS WebSocket
pub async fn tns_handler(req: HttpRequest, stream: web::Payload, tns_connections: web::Data<TnsSConnections>) -> Result<HttpResponse, Error> {
    let (res, session, stream) = handle(&req, stream)?;
    let aggregated_stream = stream.aggregate_continuations().max_continuation_size(2_usize.pow(20));

    let ws = TnsConnection {
        connection_type: ConnectionType::Tns,
        tns_connections: tns_connections.get_ref().clone(),
    };

    actix_web::rt::spawn(ws.handle_ws_tns(session, aggregated_stream));
    Ok(res)
}

// Handler for volume WebSocket
pub async fn volume_handler(req: HttpRequest, stream: web::Payload, volume_connections: web::Data<VolumeSConnections>) -> Result<HttpResponse, Error> {
    let (res, session, stream) = handle(&req, stream)?;
    let aggregated_stream = stream.aggregate_continuations().max_continuation_size(2_usize.pow(20));

    let ws = VolumeConnection {
        connection_type: ConnectionType::Volume,
        volume_connections: volume_connections.get_ref().clone(),
    };

    actix_web::rt::spawn(ws.handle_ws_volume(session, aggregated_stream));
    Ok(res)
}

