package services;
import static java.nio.charset.StandardCharsets.UTF_8;
public class ChatService {
    public static byte[] encode(String text,int mss){
        byte[] b=text.getBytes(UTF_8);
        if(b.length>mss)throw new IllegalArgumentException("chat exceeds MSS");
        System.out.println("QUEUE 8080 "+text);
        return b;
    }
    public static void deliver(byte[] b){System.out.println("CHAT IN 8080 "+new String(b,UTF_8));}
}
