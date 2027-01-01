package services;
import java.nio.*;
import java.nio.file.*;
import java.io.*;
import java.security.*;
import java.util.*;
import static java.nio.charset.StandardCharsets.UTF_8;

public class FileService implements AutoCloseable {
    private final Path dir;
    private Path temp,target;
    private OutputStream output;
    private long size,left;
    private byte[] expected;
    public FileService(Path dir)throws IOException{this.dir=Files.createDirectories(dir);}
    private static byte[] hash(Path path)throws Exception{
        var md=MessageDigest.getInstance("SHA-256");
        try(var in=new DigestInputStream(Files.newInputStream(path),md)){
            in.transferTo(OutputStream.nullOutputStream());
        }
        return md.digest();
    }
    public interface Sink {void put(int type,byte[] bytes)throws InterruptedException;}
    public static void produce(Path path,int mss,Sink sink)throws Exception{
        byte[] name=path.getFileName().toString().getBytes(UTF_8);
        if(name.length>255||!Files.isRegularFile(path))throw new IOException("invalid file");
        long count=Files.size(path);
        byte[] digest=hash(path);
        try(var in=Files.newInputStream(path)){
            System.out.println("SOURCE "+path+" bytes="+count+" SHA256="+HexFormat.of().formatHex(digest));
            sink.put(2,ByteBuffer.allocate(40+name.length).putLong(count).put(digest).put(name).array());
            while(count>0){
                byte[] part=in.readNBytes((int)Math.min(count,mss));
                if(part.length==0)throw new EOFException();
                sink.put(3,part);
                count-=part.length;
            }
        }
    }
    public void accept(int type,byte[] bytes)throws Exception{
        if(type==2){
            if(output!=null)throw new IOException("overlapping file");
            ByteBuffer b=ByteBuffer.wrap(bytes);
            left=size=b.getLong();
            expected=new byte[32]; b.get(expected);
            String name=new String(bytes,40,bytes.length-40,UTF_8).replace("/","").replace("\\","");
            if(size<0||name.isBlank()||name.equals(".")||name.equals("..")||name.contains(":"))
                throw new IOException("invalid metadata");
            target=dir.resolve(name);
            temp=Files.createTempFile(dir,"rdt",".part");
            output=new BufferedOutputStream(Files.newOutputStream(temp));
        }else{
            if(output==null||bytes.length>left)throw new IOException("bad chunk");
            output.write(bytes);
            left-=bytes.length;
        }
        if(left==0){
            output.close(); output=null;
            byte[] actual=hash(temp);
            if(!Arrays.equals(actual,expected))throw new IOException("SHA256 mismatch");
            if(Files.exists(target))target=dir.resolve(UUID.randomUUID()+".bin");
            Files.move(temp,target);temp=null;
            System.out.println("VERIFIED "+target+" bytes="+size+" SHA256="+HexFormat.of().formatHex(actual));
        }
    }
    public void close()throws IOException{
        if(output!=null)output.close();
        if(temp!=null)Files.deleteIfExists(temp);
    }
}
