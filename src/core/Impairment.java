package core;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import static java.lang.System.out;

public class Impairment {
    private final ScheduledExecutorService wire=Executors.newSingleThreadScheduledExecutor();
    private final Random rng=new Random();
    private final DatagramSocket socket;
    private double drop,flip,delay;
    private int lo,hi;
    private String once="";
    public Impairment(DatagramSocket socket){this.socket=socket;}
    public void configure(String args){
        String[] x=args.split(" +");
        if(x.length==1){once=x[0];return;}
        double d=Double.parseDouble(x[0]),f=Double.parseDouble(x[1]),j=Double.parseDouble(x[2]);
        int l=Integer.parseInt(x[3]),h=Integer.parseInt(x[4]);
        if(!(d>=0&&d<=1&&f>=0&&f<=1&&j>=0&&j<=1&&l>=0&&h>=l&&h<=60000))
            throw new IllegalArgumentException("rates or delay");
        drop=d;flip=f;delay=j;lo=l;hi=h;once="";
    }
    public void send(PacketFraming p,SocketAddress peer){
        byte[] bytes=p.encode();
        out.println("TX "+p+" crc="+HexFormat.of().formatHex(bytes,20,24));
        boolean forced=once.endsWith(":"+p.label());
        String action=forced?once.split(":")[0]:"";
        if(forced) once="";
        if(action.equals("drop")||rng.nextDouble()<drop){out.println("DROP "+p);return;}
        if(action.equals("flip")||rng.nextDouble()<flip){
            int bit=rng.nextInt(bytes.length*8);
            bytes[bit/8]^=(byte)(1<<(bit%8));
            out.println("FLIP bit="+bit+" "+p);
        }
        int ms=rng.nextDouble()<delay?rng.nextInt(lo,hi+1):0;
        if(ms>0) out.println("DELAY "+ms+"ms "+p);
        wire.schedule(()->{
            try{socket.send(new DatagramPacket(bytes,bytes.length,peer));}
            catch(Exception e){if(!socket.isClosed())out.println(e);}
        },ms,TimeUnit.MILLISECONDS);
    }
    public void close(){wire.shutdownNow();}
}
