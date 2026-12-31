package flow;

import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** 외부 인프라 없이 NotifyFlow 장애와 복구 결과를 검증한다. */
class NotifyFlowTest {

    /** SMS 장애를 복구할 때 다른 두 채널에는 추가 발송이 없어야 한다. */
    @Test void retry(){
        var n=new NotifyFlow();n.enqueue("1");n.enqueue("1");
        for(int t=0;t<=2;t++)n.tick(t,true);
        assertEquals(4,n.status().get("attempts"));n.tick(3,true);
        assertEquals(1,n.status().get("dead"));
        n.redrive();n.tick(4,false);n.redrive();n.tick(5,false);
        assertEquals(3,n.status().get("done"));assertEquals(6,n.status().get("attempts"));
    }
}
