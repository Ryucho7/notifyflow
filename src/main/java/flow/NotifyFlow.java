package flow;

import java.util.*;

/** 한 주문의 각 채널을 독립적으로 추적한다. 수신 확인과 발송 시도를 구별한다. */
public final class NotifyFlow {
    /** 고정된 모의 발송처만 사용한다. */
    public static final List<String> CHANNELS=List.of("알림톡","SMS","Push");
    private static class Job {int attempts,due; boolean done,dead;}
    private final Map<String,Job> jobs=new LinkedHashMap<>();
    private int attempts;

    /** 요청 번호와 채널을 합친 키를 재처리에도 그대로 쓴다. */
    public void enqueue(String key){
        for(String channel:CHANNELS)jobs.putIfAbsent(key+"/"+channel,new Job());
    }

    /** 실패 후 1초, 2초 간격으로 재시도하고 세 번째 실패는 실패 큐로 옮긴다. */
    public void tick(int time,boolean failed){
        jobs.forEach((key,j)->{
            if(j.done||j.dead||time<j.due)return;
            attempts++;j.attempts++;
            if(!failed||!key.endsWith("/SMS"))j.done=true;
            else if(j.attempts>=3)j.dead=true;
            else j.due=time+(1<<(j.attempts-1));
        });
    }

    /** 실패 건만 운영자가 재개한다. 이미 확인된 채널은 재발송하지 않는다. */
    public void redrive(){
        jobs.replaceAll((k,j)->j.dead?new Job():j);
    }

    /** 대기·완료·보류는 서로 배타적이다. */
    public Map<String,Integer> status(){
        int done=0,dead=0;
        for(Job j:jobs.values()){if(j.done)done++;if(j.dead)dead++;}
        return Map.of("done",done,"dead",dead,"pending",jobs.size()-done-dead,"attempts",attempts);
    }
}
