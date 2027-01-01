package core;
import services.*;
import java.util.concurrent.*;
import java.nio.file.Path;

class FlowController {
    private final BlockingQueue<PacketFraming> queue;
    private final Thread worker;
    volatile boolean paused,failed,stop;
    FlowController(int capacity,int port)throws Exception{
        if(capacity<1||capacity>65535)throw new IllegalArgumentException("capacity");
        queue=new ArrayBlockingQueue<>(capacity);
        FileService files=new FileService(Path.of("received",String.valueOf(port)));
        worker=Thread.startVirtualThread(()->{
            try(files){
                while(!stop||!queue.isEmpty()){
                    if(paused&&!stop){Thread.sleep(5);continue;}
                    var p=queue.poll(5,TimeUnit.MILLISECONDS);
                    if(p==null)continue;
                    if(p.port()==8080)ChatService.deliver(p.data());
                    else files.accept(p.type(),p.data());
                }
            }catch(Exception e){System.out.println("APPLICATION ERROR "+e);failed=true;}
        });
    }
    int free(){return queue.remainingCapacity();}
    boolean offer(PacketFraming p){return queue.offer(p);}
    void close()throws InterruptedException{stop=true;worker.join();}
}
