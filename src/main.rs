use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicU8, AtomicU64, Ordering};
static NEXT_VIEWER: AtomicU64 = AtomicU64::new(1);

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use pumpkin_data::packet::CURRENT_MC_VERSION;
use pumpkin_java_multiversion::packet::translator::PacketTranslator;
use pumpkin_java_multiversion::translate::entity_data;
use pumpkin_plugin_api::events_wit::JavaConnectionState;
use pumpkin_util::version::JavaMinecraftVersion;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const LISTEN_ADDR: &str = "0.0.0.0:25565";
const BACKEND_ADDR: &str = "127.0.0.1:25566";
const CURRENT_PROTO: i32 = 779; // 26.4.1

const STATE_LOGIN: u8 = 0;
const STATE_CONFIG: u8 = 1;
const STATE_PLAY: u8 = 2;

fn encode_varint(v: i32, out: &mut Vec<u8>) {
    let mut u = v as u32;
    loop {
        let mut b = (u & 0x7f) as u8;
        u >>= 7;
        if u != 0 {
            b |= 0x80;
        }
        out.push(b);
        if u == 0 {
            break;
        }
    }
}

fn read_varint_slice(buf: &[u8]) -> Option<(i32, usize)> {
    let mut num = 0i32;
    let mut shift = 0u32;
    for (i, &b) in buf.iter().enumerate() {
        num |= ((b & 0x7f) as i32) << shift;
        if (b & 0x80) == 0 {
            return Some((num, i + 1));
        }
        shift += 7;
        if shift > 35 {
            return None;
        }
    }
    None
}

async fn read_varint<R: AsyncReadExt + Unpin>(r: &mut R) -> std::io::Result<i32> {
    let mut num = 0i32;
    let mut shift = 0u32;
    loop {
        let b = r.read_u8().await?;
        num |= ((b & 0x7f) as i32) << shift;
        if (b & 0x80) == 0 {
            return Ok(num);
        }
        shift += 7;
        if shift > 35 {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "varint"));
        }
    }
}

async fn read_packet<R: AsyncReadExt + Unpin>(
    r: &mut R,
    threshold: i32,
) -> std::io::Result<(i32, Vec<u8>)> {
    let len = read_varint(r).await?;
    if len <= 0 || len > 8 * 1024 * 1024 {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "bad len"));
    }
    let mut raw = vec![0u8; len as usize];
    r.read_exact(&mut raw).await?;

    let body = if threshold >= 0 {
        let (data_len, off) = read_varint_slice(&raw)
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad dlen"))?;
        let rest = &raw[off..];
        if data_len == 0 {
            rest.to_vec()
        } else {
            let mut dec = ZlibDecoder::new(rest);
            let mut out = Vec::with_capacity(data_len as usize);
            dec.read_to_end(&mut out)?;
            out
        }
    } else {
        raw
    };

    let (id, off) = read_varint_slice(&body)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad id"))?;
    Ok((id, body[off..].to_vec()))
}

async fn write_packet<W: AsyncWriteExt + Unpin>(
    w: &mut W,
    id: i32,
    payload: &[u8],
    threshold: i32,
) -> std::io::Result<()> {
    let mut inner = Vec::with_capacity(5 + payload.len());
    encode_varint(id, &mut inner);
    inner.extend_from_slice(payload);

    let mut frame = Vec::with_capacity(10 + inner.len());
    if threshold >= 0 {
        if inner.len() as i32 >= threshold {
            let mut enc = ZlibEncoder::new(Vec::new(), Compression::fast());
            enc.write_all(&inner)?;
            let comp = enc.finish()?;
            let mut body = Vec::with_capacity(5 + comp.len());
            encode_varint(inner.len() as i32, &mut body);
            body.extend_from_slice(&comp);
            encode_varint(body.len() as i32, &mut frame);
            frame.extend_from_slice(&body);
        } else {
            let mut body = Vec::with_capacity(1 + inner.len());
            body.push(0);
            body.extend_from_slice(&inner);
            encode_varint(body.len() as i32, &mut frame);
            frame.extend_from_slice(&body);
        }
    } else {
        encode_varint(inner.len() as i32, &mut frame);
        frame.extend_from_slice(&inner);
    }
    w.write_all(&frame).await
}

fn parse_handshake(payload: &[u8]) -> Option<(i32, Vec<u8>, u16, i32)> {
    let (proto, o1) = read_varint_slice(payload)?;
    let (slen, o2) = read_varint_slice(&payload[o1..])?;
    let s_start = o1 + o2;
    let s_end = s_start + slen as usize;
    if payload.len() < s_end + 3 {
        return None;
    }
    let host = payload[s_start..s_end].to_vec();
    let port = u16::from_be_bytes([payload[s_end], payload[s_end + 1]]);
    let (next_state, _) = read_varint_slice(&payload[s_end + 2..])?;
    Some((proto, host, port, next_state))
}

fn build_handshake(proto: i32, host: &[u8], port: u16, next_state: i32) -> Vec<u8> {
    let mut out = Vec::with_capacity(host.len() + 16);
    encode_varint(proto, &mut out);
    encode_varint(host.len() as i32, &mut out);
    out.extend_from_slice(host);
    out.extend_from_slice(&port.to_be_bytes());
    encode_varint(next_state, &mut out);
    out
}


fn translate_merchant_offers(payload: &[u8], version: JavaMinecraftVersion) -> Option<Vec<u8>> {
    let mut off = 0usize;
    let mut out = Vec::with_capacity(payload.len());

    let (sync_id, n) = read_varint_slice(&payload[off..])?;
    off += n;
    encode_varint(sync_id, &mut out);

    let (count, n) = read_varint_slice(&payload[off..])?;
    off += n;
    encode_varint(count, &mut out);

    for _ in 0..count {
        // base_cost_a (ItemCost: item_id, count, pred_count=0)
        let (item_id, n) = read_varint_slice(&payload[off..])?;
        off += n;
        let mapped = PacketTranslator::translate_item_id(item_id as u16, version) as i32;
        encode_varint(mapped, &mut out);
        let (icount, n) = read_varint_slice(&payload[off..])?;
        off += n;
        encode_varint(icount, &mut out);
        let (preds, n) = read_varint_slice(&payload[off..])?;
        off += n;
        if preds != 0 { return None; } // fallback if complex components
        encode_varint(0, &mut out);

        // output (Slot: count, [item_id, add_comp, rem_comp])
        let (scount, n) = read_varint_slice(&payload[off..])?;
        off += n;
        encode_varint(scount, &mut out);
        if scount > 0 {
            let (oid, n) = read_varint_slice(&payload[off..])?;
            off += n;
            let omapped = PacketTranslator::translate_item_id(oid as u16, version) as i32;
            encode_varint(omapped, &mut out);
            let (add_c, n) = read_varint_slice(&payload[off..])?;
            off += n;
            let (rem_c, n) = read_varint_slice(&payload[off..])?;
            off += n;
            if add_c != 0 || rem_c != 0 { return None; }
            encode_varint(0, &mut out);
            encode_varint(0, &mut out);
        }

        // cost_b (Option<ItemCost>)
        if off >= payload.len() { return None; }
        let has_b = payload[off];
        off += 1;
        out.push(has_b);
        if has_b != 0 {
            let (bid, n) = read_varint_slice(&payload[off..])?;
            off += n;
            let bmapped = PacketTranslator::translate_item_id(bid as u16, version) as i32;
            encode_varint(bmapped, &mut out);
            let (bcount, n) = read_varint_slice(&payload[off..])?;
            off += n;
            encode_varint(bcount, &mut out);
            let (bpreds, n) = read_varint_slice(&payload[off..])?;
            off += n;
            if bpreds != 0 { return None; }
            encode_varint(0, &mut out);
        }

        // out_of_stock(1) + uses(4) + max_uses(4) + xp(4) + special_price(4) + price_mult(4) + demand(4) = 25 bytes
        if off + 25 > payload.len() { return None; }
        out.extend_from_slice(&payload[off..off + 25]);
        off += 25;
    }

    // remaining fields (villager_level, experience, is_regular, can_restock)
    out.extend_from_slice(&payload[off..]);
    Some(out)
}


fn inject_explosion_knockback(cpayload: &[u8], player_pos: (f64, f64, f64)) -> Option<Vec<u8>> {
    // V1_21_9..V26_3 CExplosion layout: center(24) + radius(4) + block_count(4) + has_knockback(1) ...
    if cpayload.len() < 33 || cpayload[32] != 0 {
        return None;
    }
    let cx = f64::from_be_bytes(cpayload[0..8].try_into().ok()?);
    let cy = f64::from_be_bytes(cpayload[8..16].try_into().ok()?);
    let cz = f64::from_be_bytes(cpayload[16..24].try_into().ok()?);
    let radius = f32::from_be_bytes(cpayload[24..28].try_into().ok()?) as f64;
    let max_dist = (radius * 2.5).max(3.0);

    let dx = player_pos.0 - cx;
    let dy = (player_pos.1 + 0.9) - cy;
    let dz = player_pos.2 - cz;
    let dist = (dx * dx + dy * dy + dz * dz).sqrt();
    if dist > max_dist {
        return None;
    }
    let impact = (1.0 - dist / max_dist).clamp(0.15, 1.0);
    let inv = if dist > 0.05 { 1.0 / dist } else { 0.0 };
    let kb_x = dx * inv * impact * 0.95;
    let kb_y = ((dy * inv).max(0.35) * 0.75 + 0.45) * impact * 1.22;
    let kb_z = dz * inv * impact * 0.95;

    let mut out = Vec::with_capacity(cpayload.len() + 24);
    out.extend_from_slice(&cpayload[..32]);
    out.push(1u8); // Some(knockback)
    out.extend_from_slice(&kb_x.to_be_bytes());
    out.extend_from_slice(&kb_y.to_be_bytes());
    out.extend_from_slice(&kb_z.to_be_bytes());
    out.extend_from_slice(&cpayload[33..]);
    Some(out)
}

fn parse_player_position(payload: &[u8]) -> Option<(i32, f64, f64, f64, f32, f32, i32)> {
    let (tp_id, n) = read_varint_slice(payload)?;
    if payload.len() < n + 60 {
        return None;
    }
    let b = &payload[n..];
    let x = f64::from_be_bytes(b[0..8].try_into().ok()?);
    let y = f64::from_be_bytes(b[8..16].try_into().ok()?);
    let z = f64::from_be_bytes(b[16..24].try_into().ok()?);
    // skip delta dx, dy, dz (b[24..48])
    let yaw = f32::from_be_bytes(b[48..52].try_into().ok()?);
    let pitch = f32::from_be_bytes(b[52..56].try_into().ok()?);
    let flags = i32::from_be_bytes(b[56..60].try_into().ok()?);
    Some((tp_id, x, y, z, yaw, pitch, flags))
}

fn build_accept_teleport(tp_id: i32, x: f64, y: f64, z: f64, yaw: f32, pitch: f32) -> Vec<u8> {
    let mut out = Vec::with_capacity(37);
    encode_varint(tp_id, &mut out);
    out.extend_from_slice(&x.to_be_bytes());
    out.extend_from_slice(&y.to_be_bytes());
    out.extend_from_slice(&z.to_be_bytes());
    out.extend_from_slice(&yaw.to_be_bytes());
    out.extend_from_slice(&pitch.to_be_bytes());
    out
}

fn rewrite_status_protocol(payload: &[u8], client_proto: i32) -> Option<Vec<u8>> {
    let (slen, off) = read_varint_slice(payload)?;
    if slen < 0 || payload.len() < off + slen as usize {
        return None;
    }
    let json_bytes = &payload[off..off + slen as usize];
    let json_str = std::str::from_utf8(json_bytes).ok()?;
    let needle = "\"protocol\":";
    let pos = json_str.find(needle)?;
    let num_start = pos + needle.len();
    let rest = &json_str[num_start..];
    let ws_len = rest.bytes().take_while(|b| b.is_ascii_whitespace()).count();
    let digits_start = num_start + ws_len;
    let digits_len = json_str[digits_start..]
        .bytes()
        .take_while(|b| b.is_ascii_digit() || *b == b'-')
        .count();
    if digits_len == 0 {
        return None;
    }
    let mut new_json = String::with_capacity(json_str.len() + 8);
    new_json.push_str(&json_str[..digits_start]);
    new_json.push_str(&client_proto.to_string());
    new_json.push_str(&json_str[digits_start + digits_len..]);

    let mut out = Vec::with_capacity(new_json.len() + 8);
    encode_varint(new_json.len() as i32, &mut out);
    out.extend_from_slice(new_json.as_bytes());
    Some(out)
}

async fn handle_client(mut client: TcpStream) -> std::io::Result<()> {
    let _ = client.set_nodelay(true);
    let (hs_id, hs_payload) = read_packet(&mut client, -1).await?;
    if hs_id != 0 {
        return Ok(());
    }
    let Some((proto, host, port, next_state)) = parse_handshake(&hs_payload) else {
        return Ok(());
    };

    let mut backend = TcpStream::connect(BACKEND_ADDR).await?;
    let _ = backend.set_nodelay(true);

    // Status ping: rewrite version.protocol for 1.21.11..26.4 so server list shows compatible
    if next_state == 1 {
        let out_hs = if (774..CURRENT_PROTO).contains(&proto) {
            build_handshake(CURRENT_PROTO, &host, port, next_state)
        } else {
            hs_payload.clone()
        };
        write_packet(&mut backend, 0, &out_hs, -1).await?;
        if (774..CURRENT_PROTO).contains(&proto) {
            if let Ok((req_id, req_payload)) = read_packet(&mut client, -1).await {
                write_packet(&mut backend, req_id, &req_payload, -1).await?;
                if let Ok((resp_id, resp_payload)) = read_packet(&mut backend, -1).await {
                    let patched = rewrite_status_protocol(&resp_payload, proto).unwrap_or(resp_payload);
                    write_packet(&mut client, resp_id, &patched, -1).await?;
                }
            }
        }
        let _ = tokio::io::copy_bidirectional(&mut client, &mut backend).await;
        return Ok(());
    }

    // Native 26.4.1 -> zero-copy passthrough
    if proto == CURRENT_PROTO {
        println!("[join] proto={proto} (native 26.4.1 zero-copy)");
        write_packet(&mut backend, 0, &hs_payload, -1).await?;
        let _ = tokio::io::copy_bidirectional(&mut client, &mut backend).await;
        return Ok(());
    }

    let version = JavaMinecraftVersion::from_protocol(proto as u32);
    println!("[join] proto={proto} -> {version:?}");
    if version == JavaMinecraftVersion::V_1_7_2 && proto != 4 {
        // unsupported protocol -> passthrough so server kicks cleanly
        write_packet(&mut backend, 0, &hs_payload, -1).await?;
        let _ = tokio::io::copy_bidirectional(&mut client, &mut backend).await;
        return Ok(());
    }

    // Rewrite handshake to 26.4.1 (779) for Pumpkin
    let new_hs = build_handshake(CURRENT_PROTO, &host, port, next_state);
    write_packet(&mut backend, 0, &new_hs, -1).await?;

    let (mut cr, mut cw) = client.into_split();
    let (mut br, mut bw) = backend.into_split();

    let state = Arc::new(AtomicU8::new(STATE_LOGIN));
    let threshold = Arc::new(AtomicI32::new(-1));
    let player_pos = Arc::new(std::sync::Mutex::new((0.0f64, 0.0f64, 0.0f64)));
    let player_rot = Arc::new(std::sync::Mutex::new((0.0f32, 0.0f32)));
    let pending_tp = Arc::new(std::sync::Mutex::new(HashMap::<i32, (f64, f64, f64, f32, f32)>::new()));

    let st_c2s = state.clone();
    let th_c2s = threshold.clone();
    let pos_c2s = player_pos.clone();
    let rot_c2s = player_rot.clone();
    let tp_c2s = pending_tp.clone();
    let c2s = tokio::spawn(async move {
        loop {
            let th = th_c2s.load(Ordering::Acquire);
            let Ok((id, payload)) = read_packet(&mut cr, -1).await else {
                break;
            };
            let st = st_c2s.load(Ordering::Acquire);
            let (out_id, out_payload) = match st {
                STATE_LOGIN => {
                    if let Some(t) = PacketTranslator::translate_connection_incoming(
                        JavaConnectionState::Login,
                        id,
                        &payload,
                        version,
                    ) {
                        t
                    } else {
                        (id, payload)
                    }
                }
                STATE_CONFIG => {
                    if let Some(t) = PacketTranslator::translate_connection_incoming(
                        JavaConnectionState::Config,
                        id,
                        &payload,
                        version,
                    ) {
                        t
                    } else {
                        (id, payload)
                    }
                }
                _ => {
                    let (cur_yaw, cur_pitch) = rot_c2s.lock().map(|g| *g).unwrap_or((0.0, 0.0));
                    if let Some((tid, tp)) = PacketTranslator::translate_incoming_packet(
                        id,
                        &payload,
                        version,
                        || (cur_yaw, cur_pitch),
                    ) {
                        // Fix ACCEPT_TELEPORTATION (id=0) for < 26.3: pumpkin-java-multiversion writes (0,0,0,0,0)
                        // which vanilla 26.4.1 rejects as Invalid move player packet.
                        if tid == 0 && version < JavaMinecraftVersion::V_26_3 {
                            if let Some((tp_id, _)) = read_varint_slice(&payload) {
                                let target = tp_c2s.lock().ok().and_then(|mut m| m.remove(&tp_id));
                                if let Some((x, y, z, yaw, pitch)) = target {
                                    (tid, build_accept_teleport(tp_id, x, y, z, yaw, pitch))
                                } else {
                                    let (px, py, pz) = pos_c2s.lock().map(|g| *g).unwrap_or((0.0, 0.0, 0.0));
                                    (tid, build_accept_teleport(tp_id, px, py, pz, cur_yaw, cur_pitch))
                                }
                            } else {
                                (tid, tp)
                            }
                        } else {
                            (tid, tp)
                        }
                    } else {
                        (id, payload)
                    }
                }
            };
            if st == STATE_PLAY && (out_id == 30 || out_id == 31) && out_payload.len() >= 24 {
                if let (Ok(xb), Ok(yb), Ok(zb)) = (
                    out_payload[0..8].try_into(),
                    out_payload[8..16].try_into(),
                    out_payload[16..24].try_into(),
                ) {
                    if let Ok(mut g) = pos_c2s.lock() {
                        *g = (f64::from_be_bytes(xb), f64::from_be_bytes(yb), f64::from_be_bytes(zb));
                    }
                }
                if out_id == 31 && out_payload.len() >= 32 {
                    if let (Ok(yb), Ok(pb)) = (out_payload[24..28].try_into(), out_payload[28..32].try_into()) {
                        if let Ok(mut g) = rot_c2s.lock() {
                            *g = (f32::from_be_bytes(yb), f32::from_be_bytes(pb));
                        }
                    }
                }
            }
            if write_packet(&mut bw, out_id, &out_payload, th).await.is_err() {
                break;
            }
            if st == STATE_LOGIN && out_id == 3 {
                st_c2s.store(STATE_CONFIG, Ordering::Release);
            } else if st == STATE_CONFIG && out_id == 3 {
                st_c2s.store(STATE_PLAY, Ordering::Release);
            }
        }
    });

    let viewer_id = NEXT_VIEWER.fetch_add(1, Ordering::Relaxed) as u128;
    entity_data::join_viewer(viewer_id);
    let st_s2c = state.clone();
    let th_s2c = threshold.clone();
    let pos_s2c = player_pos.clone();
    let rot_s2c = player_rot.clone();
    let tp_s2c = pending_tp.clone();
    let s2c = tokio::spawn(async move {
        let mut pending_th = -1i32;
        loop {
            let th = th_s2c.load(Ordering::Acquire);
            let Ok((id, payload)) = read_packet(&mut br, th).await else {
                break;
            };
            let st = st_s2c.load(Ordering::Acquire);
            if st == STATE_LOGIN && id == 3 {
                if let Some((new_th, _)) = read_varint_slice(&payload) {
                    pending_th = new_th;
                    continue; // keep client uncompressed
                }
            }
            if st == STATE_LOGIN && id == 2 {
                let (out_id, out_payload) = PacketTranslator::translate_connection_outgoing(
                    JavaConnectionState::Login,
                    id,
                    &payload,
                    version,
                )
                .unwrap_or((id, payload));
                if write_packet(&mut cw, out_id, &out_payload, -1).await.is_err() {
                    break;
                }
                if pending_th >= 0 {
                    th_s2c.store(pending_th, Ordering::Release);
                }
                continue;
            }
            if st == STATE_PLAY && id == 74 {
                if let Some((tp_id, rx, ry, rz, ryaw, rpitch, flags)) = parse_player_position(&payload) {
                    let (px, py, pz) = pos_s2c.lock().map(|g| *g).unwrap_or((0.0, 0.0, 0.0));
                    let (cyaw, cpitch) = rot_s2c.lock().map(|g| *g).unwrap_or((0.0, 0.0));
                    let x = if (flags & 0x01) != 0 { px + rx } else { rx };
                    let y = if (flags & 0x02) != 0 { py + ry } else { ry };
                    let z = if (flags & 0x04) != 0 { pz + rz } else { rz };
                    let yaw = if (flags & 0x08) != 0 { cyaw + ryaw } else { ryaw };
                    let pitch = if (flags & 0x10) != 0 { cpitch + rpitch } else { rpitch };
                    if let Ok(mut g) = pos_s2c.lock() {
                        *g = (x, y, z);
                    }
                    if let Ok(mut g) = rot_s2c.lock() {
                        *g = (yaw, pitch);
                    }
                    if let Ok(mut m) = tp_s2c.lock() {
                        if m.len() > 64 {
                            m.clear();
                        }
                        m.insert(tp_id, (x, y, z, yaw, pitch));
                    }
                }
            }
            let out = match st {
                STATE_LOGIN => PacketTranslator::translate_connection_outgoing(
                    JavaConnectionState::Login,
                    id,
                    &payload,
                    version,
                )
                .or(Some((id, payload))),
                STATE_CONFIG => PacketTranslator::translate_connection_outgoing(
                    JavaConnectionState::Config,
                    id,
                    &payload,
                    version,
                ),
                _ => {
                    if version == CURRENT_MC_VERSION || version == JavaMinecraftVersion::V_26_4 {
                        Some((id, payload))
                    } else if id == 134 && version < JavaMinecraftVersion::V_26_3 {
                        // Drop UPDATE_ADVANCEMENTS for < 26.3: avoids DecoderException on 26.4.1 advancement payloads
                        None
                    } else {
                        entity_data::for_viewer(viewer_id, || {
                            let res = PacketTranslator::translate_outgoing_packet(id, &payload, version);
                            if id == 54 {
                                if let Some((cid, cpayload)) = res {
                                    if let Some(fixed) = translate_merchant_offers(&cpayload, version) {
                                        return Some((cid, fixed));
                                    }
                                    return Some((cid, cpayload));
                                }
                            }
                            if id == 37 && version >= JavaMinecraftVersion::V_1_21_9 && version < JavaMinecraftVersion::V_26_4 {
                                if let Some((cid, cpayload)) = res {
                                    let ppos = pos_s2c.lock().map(|g| *g).unwrap_or((0.0, 0.0, 0.0));
                                    if let Some(fixed) = inject_explosion_knockback(&cpayload, ppos) {
                                        return Some((cid, fixed));
                                    }
                                    return Some((cid, cpayload));
                                }
                            }
                            res
                        })
                    }
                }
            };
            if let Some((out_id, out_payload)) = out {
                if write_packet(&mut cw, out_id, &out_payload, -1).await.is_err() {
                    break;
                }
            }
        }
    });

    tokio::select! {
        _ = c2s => {},
        _ = s2c => {},
    }
    entity_data::forget_viewer(viewer_id);
    Ok(())
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind(LISTEN_ADDR).await?;
    println!("[rust-proxy] listening on {LISTEN_ADDR} -> {BACKEND_ADDR} (native 26.4.1 zero-copy + multiversion)");
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                tokio::spawn(async move {
                    let _ = handle_client(stream).await;
                });
            }
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    }
}
