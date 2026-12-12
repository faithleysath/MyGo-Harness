use super::{INBOUND_QUEUE_CAP, InboundNat4Packet, Nat4DirectHub, is_nat4_addr};
use iroh::endpoint::transports::{
    CustomEndpoint, CustomSender, CustomTransport, RecvInfo, Transmit,
};
use iroh_base::CustomAddr;
use std::{
    io,
    sync::{Arc, atomic::Ordering},
    task::{Context, Poll},
};
use tokio::sync::mpsc;

// ---------------------------------------------------------------------------
// iroh CustomTransport / CustomEndpoint / CustomSender implementation
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct Nat4DirectTransport {
    hub: Arc<Nat4DirectHub>,
}

impl Nat4DirectTransport {
    pub fn new(hub: Arc<Nat4DirectHub>) -> Arc<Self> {
        Arc::new(Self { hub })
    }
}

impl CustomTransport for Nat4DirectTransport {
    fn bind(&self) -> io::Result<Box<dyn CustomEndpoint>> {
        let (tx, rx) = mpsc::channel(INBOUND_QUEUE_CAP);
        *self.hub.inbound_tx.lock().unwrap() = Some(tx);
        Ok(Box::new(Nat4DirectEndpoint {
            hub: self.hub.clone(),
            rx,
        }))
    }
}

#[derive(Debug)]
pub(super) struct Nat4DirectEndpoint {
    hub: Arc<Nat4DirectHub>,
    rx: mpsc::Receiver<InboundNat4Packet>,
}

impl CustomEndpoint for Nat4DirectEndpoint {
    fn watch_local_addrs(&self) -> n0_watcher::Direct<Vec<CustomAddr>> {
        self.hub.local_addrs.watch()
    }

    fn create_sender(&self) -> Arc<dyn CustomSender> {
        Arc::new(Nat4DirectSender {
            hub: self.hub.clone(),
        })
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context,
        bufs: &mut [io::IoSliceMut<'_>],
        metas: &mut [noq_udp::RecvMeta],
        recv_infos: &mut [RecvInfo],
    ) -> Poll<io::Result<usize>> {
        let cap = bufs.len().min(metas.len()).min(recv_infos.len());
        if cap == 0 {
            return Poll::Ready(Ok(0));
        }
        let mut packets = Vec::with_capacity(cap.min(16));
        loop {
            packets.clear();
            match self.rx.poll_recv_many(cx, &mut packets, cap) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(0) => {
                    return Poll::Ready(Err(io::Error::other("nat4 direct channel closed")));
                }
                Poll::Ready(_) => {}
            }
            let mut count = 0usize;
            for pkt in packets.drain(..) {
                if pkt.payload.len() > bufs[count].len() {
                    continue;
                }
                bufs[count][..pkt.payload.len()].copy_from_slice(&pkt.payload);
                metas[count].len = pkt.payload.len();
                metas[count].stride = pkt.payload.len();
                metas[count].ecn = None;
                metas[count].dst_ip = None;
                recv_infos[count] = RecvInfo::new(pkt.from, None);
                count += 1;
                if count >= cap {
                    break;
                }
            }
            if count > 0 {
                return Poll::Ready(Ok(count));
            }
        }
    }
}

#[derive(Debug)]
struct Nat4DirectSender {
    hub: Arc<Nat4DirectHub>,
}

impl CustomSender for Nat4DirectSender {
    fn is_valid_send_addr(&self, addr: &CustomAddr) -> bool {
        is_nat4_addr(addr)
    }

    fn poll_send(
        &self,
        cx: &mut Context,
        dst: &CustomAddr,
        _src: Option<&CustomAddr>,
        transmit: &Transmit<'_>,
    ) -> Poll<io::Result<()>> {
        let Some(tunnel) = self.hub.lookup_tunnel(dst) else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "nat4 direct tunnel not active",
            )));
        };
        tunnel
            .last_active_ms
            .store(mygo_base::utc::now_ms(), Ordering::Relaxed);
        if let Some(seg) = transmit.segment_size
            && seg > 0
        {
            for chunk in transmit.contents.chunks(seg) {
                match tunnel.sock.poll_send_to(cx, chunk, tunnel.remote) {
                    Poll::Ready(Ok(_)) => {}
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            Poll::Ready(Ok(()))
        } else {
            match tunnel
                .sock
                .poll_send_to(cx, transmit.contents, tunnel.remote)
            {
                Poll::Ready(Ok(_)) => Poll::Ready(Ok(())),
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        }
    }
}
