package core;
import services.*;
import java.net.*;
import java.nio.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import static core.PacketFraming.*;
import static core.SessionManager.State.*;
import static java.lang.System.out;

public class RdtEngine {
    record Item(int type,byte[] data){}
    private final DatagramSocket socket;
    private SocketAddress peer;
    private final FlowController flow;
    private final SessionManager session;
    private final Impairment net;
    private final Queue<Item> chat=new ArrayDeque<>();
    private final BlockingQueue<Item> file=new ArrayBlockingQueue<>(64);
    private final Deque<PacketFraming> pending=new ArrayDeque<>();
    private final Queue<String> commands=new ConcurrentLinkedQueue<>();
    private final int proposal;
    private int base=new Random().nextInt() & Integer.MAX_VALUE;
    private int next=base,expected,window,rto=1000,tries;
    private long deadline;
    private boolean advertisedZero,blocked,done;
    private volatile boolean producing,readFailed;
    private static final byte[] EMPTY={};
    private static long now(){return System.nanoTime()/1000000;}

    public RdtEngine(DatagramSocket socket,SocketAddress peer,int mss,int capacity,String fault)throws Exception{
        this.socket=socket;this.peer=peer;proposal=mss;
        session=new SessionManager(peer!=null,mss);
        flow=new FlowController(capacity,socket.getLocalPort());
        net=new Impairment(socket);
        if(!fault.isEmpty())net.configure(fault);
        socket.setSoTimeout(5);
    }
    private PacketFraming packet(int seq,int flags,int type,byte[] data){
        int free=flow.free();
        advertisedZero=free==0;
        return new PacketFraming(seq,expected,flags,type,free,data);
    }
    private void control(int flags){net.send(packet(next,ACK|flags,0,EMPTY),peer);}
    private void reliable(int flags,int type,byte[] data){
        var p=packet(next++,flags,type,data);
        if(pending.isEmpty())deadline=now()+rto;
        pending.add(p);
        net.send(p,peer);
    }
    private void hello(int flags){
        tries=1;
        reliable(flags,0,ByteBuffer.allocate(2).putShort((short)proposal).array());
    }
    private void timeout(){
        if(pending.isEmpty()||now()<deadline)return;
        if(session.state==SENT&&tries>=5){out.println("CONNECT FAILED");done=true;return;}
        tries++;
        rto=Math.min(8000,2*rto);
        out.println("TIMEOUT base="+Integer.toUnsignedLong(base)+" RTO="+rto);
        for(var p:pending){
            out.println("RETRY "+p);
            net.send(packet(p.seq(),p.flags(),p.type(),p.data()),peer);
        }
        deadline=now()+rto;
    }
    // Modular subtraction is unambiguous inside the eight-segment window.
    private void acknowledge(PacketFraming p){
        int advance=p.ack()-base;
        if(advance<0||advance>pending.size())return;
        window=p.win();
        if(advance==0){
            if(!pending.isEmpty())out.println("DUP/UPDATE ack="+Integer.toUnsignedLong(base)+" w="+window);
            return;
        }
        for(int i=0;i<advance;i++)pending.remove();
        base=p.ack();rto=1000;deadline=now()+rto;
        out.println("ADVANCE base="+Integer.toUnsignedLong(base)+" RTO=1000");
    }
    private void receive(PacketFraming p,SocketAddress from){
        out.println("RX "+p);
        int f=p.flags();
        if((f&SYN)!=0){
            int m=ByteBuffer.wrap(p.data()).getChar();
            if(m<295||m>1400)return;
            if(session.state==LISTEN&&f==SYN || session.state==SENT&&f==3&&p.ack()==next){
                peer=from;window=p.win();session.remoteIsn=p.seq();expected=p.seq()+1;
                session.mss=Math.min(m,proposal);
                if(f==SYN){session.state=REPLY;hello(SYN|ACK);}
                else{acknowledge(p);control(0);session.open(now());}
            }else if(p.seq()==session.remoteIsn){
                if(session.state==REPLY&&f==SYN)net.send(pending.getFirst(),peer);
                else if(session.state==OPEN&&f==3)control(0);
            }
            return;
        }
        if(session.state==LISTEN||session.state==SENT||p.data().length>session.mss)return;
        if(session.state==REPLY){
            if(p.ack()!=next)return;
            session.open(now());
        }
        session.heard(now());
        acknowledge(p);
        if((f&PING)!=0){control(PONG);return;}
        if(p.type()==0&&(f&FIN)==0)return;
        if(session.finReceived||p.seq()!=expected){
            out.println("DISCARD duplicate/out-of-order expected="+Integer.toUnsignedLong(expected));
        }else if((f&FIN)!=0){
            session.finReceived=session.closing=true;expected++;
        }else if(flow.offer(p))expected++;
        else out.println("BUFFER FULL");
        control(0);
    }
    private void command(String cmd){
        try{
            if(cmd.startsWith("/net ")){net.configure(cmd.substring(5));out.println("NET "+cmd.substring(5));return;}
            if(cmd.equals("/pause")||cmd.equals("/resume")){
                flow.paused=cmd.equals("/pause");out.println(cmd);return;
            }
            if(session.state!=OPEN||session.closing){
                if(cmd.equals("/quit")&&session.state==LISTEN)done=true;
                else out.println("Not accepting data");
                return;
            }
            if(cmd.equals("/quit")){
                session.closing=true;
                out.println("DRAIN queued="+(file.size()+chat.size())+" pending="+pending.size());
            }else if(cmd.startsWith("/file ")){
                if(producing||!file.isEmpty()||pending.stream().anyMatch(p->p.port()==9090)){
                    out.println("File busy");return;
                }
                producing=true;
                Thread.startVirtualThread(()->{
                    try{FileService.produce(Path.of(cmd.substring(6)),session.mss,
                        (t,b)->file.put(new Item(t,b)));}
                    catch(Exception e){out.println("FILE ERROR "+e);readFailed=true;}
                    finally{producing=false;}
                });
            }else chat.add(new Item(1,ChatService.encode(cmd,session.mss)));
        }catch(RuntimeException e){out.println("Invalid command "+e);}
    }
    private void tick(){
        timeout();
        if(session.state==WAIT){done=now()>=session.end;return;}
        if(session.state!=OPEN)return;
        if(advertisedZero&&flow.free()>0){out.println("WINDOW UPDATE");control(0);}
        if(session.probe(now())){
            if(session.pings==5){out.println("PEER LOST");done=true;return;}
            out.println("PROBE "+(++session.pings));control(PING);
        }
        if(blocked!=(window==0)){blocked=!blocked;out.println(blocked?"STOP w=0":"RESUME w="+window);}
        while(pending.size()<Math.min(8,window)){
            Item item=chat.poll();
            if(item!=null)out.println("SELECT CHAT fileQueued="+file.size());
            else item=file.poll();
            if(item==null)break;
            reliable(ACK,item.type,item.data);
        }
        if(session.closing&&!session.finSent&&!producing&&file.isEmpty()&&chat.isEmpty()&&pending.isEmpty()&&window>0){
            session.finSent=true;reliable(FIN|ACK,0,EMPTY);
        }
        if(session.finReceived&&session.finSent&&pending.isEmpty()){
            session.state=WAIT;session.end=now()+2000;out.println("TIME_WAIT 2000ms");
        }
    }
    public void run()throws Exception{
        Thread.startVirtualThread(()->new java.io.BufferedReader(new java.io.InputStreamReader(System.in))
            .lines().forEach(commands::add));
        byte[] buf=new byte[65535];
        try{
            if(peer!=null)hello(SYN);
            while(!done&&!flow.failed&&!readFailed){
                for(int i=0;i<32&&!commands.isEmpty();i++)command(commands.remove());
                tick();
                if(done)break;
                DatagramPacket d=new DatagramPacket(buf,buf.length);
                try{socket.receive(d);}catch(SocketTimeoutException e){continue;}
                if(peer!=null&&!peer.equals(d.getSocketAddress()))continue;
                try{receive(PacketFraming.decode(Arrays.copyOf(buf,d.getLength())),d.getSocketAddress());}
                catch(IllegalArgumentException e){out.println("IGNORE "+e.getMessage()+" no ACK");}
            }
        }finally{net.close();socket.close();flow.close();out.println("SOCKET CLOSED");}
    }
}
