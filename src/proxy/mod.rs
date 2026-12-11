mod connection;
mod forwarder;
pub mod protocol;
mod server;
mod stats;
pub mod tls;

pub use connection::ConnectionHandler;
pub use server::start;

use bytes::BytesMut;
use mqttbytes::v4::Packet;
use mqttbytes::Error as MqttError;

const MAX_PACKET_SIZE: usize = 10 * 1024 * 1024;

pub fn write_packet(packet: &Packet, buf: &mut BytesMut) -> Result<usize, MqttError> {
    match packet {
        Packet::Connect(connect) => connect.write(buf),
        Packet::ConnAck(connack) => connack.write(buf),
        Packet::Publish(publish) => publish.write(buf),
        Packet::PubAck(puback) => puback.write(buf),
        Packet::PubRec(pubrec) => pubrec.write(buf),
        Packet::PubRel(pubrel) => pubrel.write(buf),
        Packet::PubComp(pubcomp) => pubcomp.write(buf),
        Packet::Subscribe(subscribe) => subscribe.write(buf),
        Packet::SubAck(suback) => suback.write(buf),
        Packet::Unsubscribe(unsubscribe) => unsubscribe.write(buf),
        Packet::UnsubAck(unsuback) => unsuback.write(buf),
        Packet::PingReq => mqttbytes::v4::PingReq.write(buf),
        Packet::PingResp => mqttbytes::v4::PingResp.write(buf),
        Packet::Disconnect => mqttbytes::v4::Disconnect.write(buf),
    }
}
