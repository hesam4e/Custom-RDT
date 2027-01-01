import java.net.*;
import core.RdtEngine;
public class Main {
    public static void main(String[] args)throws Exception{
        if(args.length<3){
            System.out.println("Main bindIP localPort listen|host:port [MSS] [capacity] [fault]");
            return;
        }
        String[] dest=args[2].split(":");
        var peer=args[2].equals("listen")?null:new InetSocketAddress(dest[0],Integer.parseInt(dest[1]));
        try(var socket=new DatagramSocket(new InetSocketAddress(args[0],Integer.parseInt(args[1])))){
            System.out.println("PID="+ProcessHandle.current().pid()+" local="+socket.getLocalSocketAddress()
                +" peer="+(peer==null?"LISTEN":peer));
            new RdtEngine(socket,peer,args.length>3?Integer.parseInt(args[3]):1024,
                args.length>4?Integer.parseInt(args[4]):32,args.length>5?args[5]:"").run();
        }
    }
}
