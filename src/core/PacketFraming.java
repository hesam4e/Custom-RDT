package core;
import java.nio.*;
import java.util.zip.CRC32;

public record PacketFraming(int seq,int ack,int flags,int type,int win,byte[] data) {
    public static final int SYN=1, ACK=2, FIN=4, PING=8, PONG=16;
    public int port(){return type==0?0:type==1?8080:9090;}
    public String label(){
        return switch(flags){
            case SYN -> "SYN";
            case SYN|ACK -> "SYN-ACK";
            case FIN|ACK -> "FIN-ACK";
            case PING|ACK -> "PING-ACK";
            case PONG|ACK -> "PONG-ACK";
            default -> switch(type){case 1->"CHAT";case 2->"META";case 3->"CHUNK";default->"ACK";};
        };
    }
    public String toString(){
        return "%s s=%d a=%d w=%d port=%d len=%d".formatted(label(),Integer.toUnsignedLong(seq),
            Integer.toUnsignedLong(ack),win,port(),data.length);
    }
    private static int crc(byte[] bytes){
        CRC32 c=new CRC32();
        c.update(bytes);
        return (int)c.getValue();
    }
    public byte[] encode(){
        ByteBuffer b=ByteBuffer.allocate(24+data.length);
        b.putInt(seq).putInt(ack).putShort((short)port()).putShort((short)port())
         .put((byte)flags).put((byte)type).putShort((short)win).putShort((short)data.length)
         .putShort((short)0).putInt(0).put(data);
        b.putInt(20,crc(b.array()));
        return b.array();
    }
    // Input is a private copy of a datagram.
    public static PacketFraming decode(byte[] bytes){
        if(bytes.length<24) throw new IllegalArgumentException("short");
        ByteBuffer b=ByteBuffer.wrap(bytes);
        int check=b.getInt(20);
        b.putInt(20,0);
        if(check!=crc(bytes)) throw new IllegalArgumentException("CRC failure");
        int s=b.getInt(),a=b.getInt(),src=b.getChar(),dst=b.getChar();
        int f=b.get()&255,t=b.get()&255,w=b.getChar(),n=b.getChar();
        PacketFraming p=new PacketFraming(s,a,f,t,w,java.util.Arrays.copyOfRange(bytes,24,bytes.length));
        boolean valid=t==0 ? switch(f){
            case 1,3 -> n==2;
            case 2,6,10,18 -> n==0;
            default -> false;
        } : f==ACK && (t==1 || t==2 && n>=41 && n<=295 || t==3 && n>0);
        if(!valid || b.getChar()!=0 || n!=bytes.length-24 || src!=p.port() || dst!=src)
            throw new IllegalArgumentException("bad header");
        return p;
    }
}
