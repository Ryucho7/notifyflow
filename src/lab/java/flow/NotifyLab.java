package flow;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;

/** Kafka 주문을 세 모의 채널로 분배한다. 실제 수신자와 외부 발송 API는 없다. */
@org.springframework.scheduling.annotation.EnableScheduling
@SpringBootApplication
public class NotifyLab {
    private final JdbcTemplate db;
    private final RabbitTemplate rabbit;
    public NotifyLab(JdbcTemplate db,RabbitTemplate rabbit){this.db=db;this.rabbit=rabbit;}
    /** 내부 브로커만 사용하는 알림 워커를 시작한다. */
    public static void main(String[] args){SpringApplication.run(NotifyLab.class,args);}

    /** 대기 시간이 다른 큐를 분리하고 TTL 만료 후 작업 큐로 되돌린다. */
    @Bean Declarables queues(){
        return new Declarables(new Queue("send"),new Queue("dlq"),delay(1),delay(2));
    }
    private Queue delay(int seconds){
        return QueueBuilder.durable("delay"+seconds).ttl(1000*seconds)
            .deadLetterExchange("").deadLetterRoutingKey("send").build();
    }
    /** 발행 확인 전에는 원본 메시지를 완료하지 않는다. 중복 전달은 채널 키로 흡수한다. */
    private void publish(String queue,String job){
        rabbit.invoke(ops->{ops.convertAndSend(queue,job);ops.waitForConfirmsOrDie(5000);return true;});
    }
    /** 실습은 처리하지 못한 레코드를 건너뛰지 않는다. 원인 수정 전 해당 파티션이 정지할 수 있다. */
    @org.springframework.context.annotation.Bean
    org.springframework.kafka.listener.DefaultErrorHandler holdOffset(){
        return new org.springframework.kafka.listener.DefaultErrorHandler(
            new org.springframework.util.backoff.FixedBackOff(3000L,org.springframework.util.backoff.FixedBackOff.UNLIMITED_ATTEMPTS));
    }

    /** 동일 이벤트가 다시 들어와도 채널별로 같은 키를 부여한다. */
    @KafkaListener(topics="center.public.outbox",groupId="notify-v1")
    public void distribute(String value) throws Exception{
        String event=new ObjectMapper().readTree(value).required("event_id").asText();
        for(String channel:new String[]{"alim","sms","push"})publish("send",event+"|"+channel+"|1");
    }
    @org.springframework.beans.factory.annotation.Autowired
    private org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry listeners;

    /** 운영자가 실습 DB의 장애를 해제할 때에만 실패 큐를 다시 읽는다. */
    @org.springframework.scheduling.annotation.Scheduled(fixedDelay=1000)
    public void recovery(){
        var listener=listeners.getListenerContainer("recovery");
        if(db.queryForObject("select failed from fault",Boolean.class)){
            if(listener.isRunning())listener.stop();
        }else if(!listener.isRunning())listener.start();
    }
    /** 채널과 주문 키를 유지한 채로 최초 시도부터 다시 시작한다. */
    @RabbitListener(id="recovery",queues="dlq",autoStartup="false")
    public void redrive(String job){
        publish("send",job.substring(0,job.lastIndexOf('|')+1)+"1");
    }

    /** 명시적 모의 실패만 재시도한다. DB에 기록한 1건이 발송 자체를 대신한다. */
    @RabbitListener(queues="send")
    public void deliver(String job){
        String[] parts=job.split("\\|");
        String key=parts[0]+"|"+parts[1];
        int attempt=Integer.parseInt(parts[2]);
        if(db.queryForObject("select count(*) from deliveries where id=?",Integer.class,key)>0)return;
        if(parts[1].equals("sms")&&db.queryForObject("select failed from fault",Boolean.class)){
            publish(attempt>=3?"dlq":"delay"+attempt,key+"|"+(attempt+1));
            return;
        }
        db.update("insert into deliveries values (?,?,?) on conflict do nothing",key,parts[1],attempt);
    }
}
