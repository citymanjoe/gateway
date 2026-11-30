package com.gateway.gateway.smpp;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class SmppPduCodec {

    public static final int CMD_BIND_TRANSCEIVER      = 0x00000009;
    public static final int CMD_BIND_TRANSCEIVER_RESP = 0x80000009;
    public static final int CMD_SUBMIT_SM             = 0x00000004;
    public static final int CMD_SUBMIT_SM_RESP        = 0x80000004;
    public static final int CMD_DELIVER_SM            = 0x00000005;
    public static final int CMD_DELIVER_SM_RESP       = 0x80000005;
    public static final int CMD_ENQUIRE_LINK          = 0x00000015;
    public static final int CMD_ENQUIRE_LINK_RESP     = 0x80000015;

    public static final int STATUS_ROK                = 0x00000000;
    public static final int STATUS_RTHROTTLED         = 0x00000058;

    public record Pdu(int commandId, int commandStatus, int sequenceNumber, byte[] body) {}

    public static byte[] encodePdu(int commandId, int commandStatus, int sequenceNumber, byte[] body) {
        int bodyLen = (body != null) ? body.length : 0;
        int totalLen = 16 + bodyLen;
        ByteBuffer buf = ByteBuffer.allocate(totalLen);
        buf.putInt(totalLen);
        buf.putInt(commandId);
        buf.putInt(commandStatus);
        buf.putInt(sequenceNumber);
        if (bodyLen > 0) {
            buf.put(body);
        }
        return buf.array();
    }

    public static Pdu readPdu(DataInputStream in) throws IOException {
        int totalLen = in.readInt();
        if (totalLen < 16 || totalLen > 65536) {
            throw new IOException("Corrupt SMPP PDU length: " + totalLen);
        }
        int commandId = in.readInt();
        int commandStatus = in.readInt();
        int sequenceNumber = in.readInt();
        byte[] body = new byte[totalLen - 16];
        if (body.length > 0) {
            in.readFully(body);
        }
        return new Pdu(commandId, commandStatus, sequenceNumber, body);
    }

    public static byte[] encodeBindTrxBody(String systemId, String password) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeCString(out, systemId);
        writeCString(out, password);
        writeCString(out, "SMPP"); // system_type
        out.write(0x34);           // interface_version 3.4
        out.write(0x00);           // addr_ton
        out.write(0x00);           // addr_npi
        writeCString(out, "");     // address_range
        return out.toByteArray();
    }

    public static byte[] encodeSubmitSmBody(String senderId, String msisdn, String message) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeCString(out, "");       // service_type
        out.write(0x05);             // source_addr_ton (Alphanumeric)
        out.write(0x00);             // source_addr_npi
        writeCString(out, senderId);
        out.write(0x01);             // dest_addr_ton (International)
        out.write(0x01);             // dest_addr_npi
        writeCString(out, msisdn);
        out.write(0x00);             // esm_class
        out.write(0x00);             // protocol_id
        out.write(0x01);             // priority_flag
        writeCString(out, "");       // schedule_delivery_time
        writeCString(out, "");       // validity_period
        out.write(0x01);             // registered_delivery (Request SMSC DLR)
        out.write(0x00);             // replace_if_present_flag
        out.write(0x00);             // data_coding (GSM 7-bit default)
        out.write(0x00);             // sm_default_msg_id

        byte[] payload = message.getBytes(StandardCharsets.UTF_8);
        out.write(payload.length);
        out.write(payload);
        return out.toByteArray();
    }

    public static String readCString(byte[] data, int offset) {
        int end = offset;
        while (end < data.length && data[end] != 0x00) {
            end++;
        }
        return new String(data, offset, end - offset, StandardCharsets.US_ASCII);
    }

    private static void writeCString(ByteArrayOutputStream out, String val) throws IOException {
        out.write(val.getBytes(StandardCharsets.US_ASCII));
        out.write(0x00);
    }
}