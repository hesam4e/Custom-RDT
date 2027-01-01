package core;
class SessionManager {
    enum State {LISTEN,SENT,REPLY,OPEN,WAIT}
    State state;
    boolean closing,finSent,finReceived;
    int mss,remoteIsn,pings;
    long probeAt,end;
    SessionManager(boolean active,int proposal){
        if(proposal<295||proposal>1400)throw new IllegalArgumentException("MSS");
        state=active?State.SENT:State.LISTEN;
        mss=proposal;
    }
    void heard(long now){probeAt=now+5000;pings=0;}
    void open(long now){
        state=State.OPEN;heard(now);
        System.out.println("ESTABLISHED MSS="+mss);
    }
    boolean probe(long now){
        if(now<probeAt)return false;
        probeAt=now+1000;
        return true;
    }
}
