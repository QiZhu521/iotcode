package com.qizhu.iot;

import com.qizhu.iot.mqtt.listener.MqttListener;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
class IotApplicationTests {

    @Autowired
    private MqttListener mqttListener;
    @Test
    void contextLoads() {
//        mqttListener.send("iot", "/38/C10104073916/property/post/wzr", "1");
        String topic="/38/C10104073912/function/get/wzr";
        String[] split = topic.split("/");
        String addr = split[2];
        System.out.println(addr);
    }

}
