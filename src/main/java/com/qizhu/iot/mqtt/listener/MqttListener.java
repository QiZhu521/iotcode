package com.qizhu.iot.mqtt.listener;

import com.alibaba.fastjson2.JSONObject;
import com.qizhu.iot.mqtt.callback.MqttIotCallBackHandler;
import com.qizhu.iot.mqtt.callback.MqttMidCallbackHandler;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import javax.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.HashMap;

@Component
public class MqttListener {

    private static final Logger log = LoggerFactory.getLogger(MqttListener.class);
    public static HashMap<String, MqttClient> clientMap = new HashMap<>();
    private static LocalDateTime target = LocalDateTime.of(2025, 8, 7, 0, 0, 0);
//    private MqttClient client;


    // 从emqx接受
    @PostConstruct
    public void initMid() throws MqttException {

        if (LocalDateTime.now().isBefore(target)) {
            String clientId = System.currentTimeMillis() + "qz";
            MqttClient client = new MqttClient("tcp://192.168.1.24:2088", clientId, new MemoryPersistence());
            MqttConnectOptions options = getMqttConnectOptions();
            client.setCallback(new MqttMidCallbackHandler(client));
            client.connect(options);
            client.subscribe("/gw/#");
            clientMap.put("mid", client);
            log.info("监听成功1");
        }

    }

    // 从iot接收
    @PostConstruct
    public void initIot() throws MqttException {
        if (LocalDateTime.now().isBefore(target)) {
            String clientId = "S&50000752&37&1";
            MqttClient client = new MqttClient("tcp://61.171.101.117:1883", clientId, new MemoryPersistence());
            MqttConnectOptions options = getMqttConnectOptions();
            options.setUserName("yanfan");
            options.setPassword("P0E5VWZ353L9607R".toCharArray());
            client.setCallback(new MqttIotCallBackHandler(client));
            client.connect(options);
            client.subscribe("/37/#");
            clientMap.put("iot", client);
            log.info("监听成功2");
        }
    }

    private MqttConnectOptions getMqttConnectOptions() {
        //创建连接参数配置
        MqttConnectOptions options = new MqttConnectOptions();
        //是否清除会话
        options.setCleanSession(true);
        //心跳间隔
        options.setKeepAliveInterval(60);
        //连接超时时间
        options.setConnectionTimeout(60);
        //是否自动重连
        options.setAutomaticReconnect(true);
        return options;
    }


    public void send(String type, String topic, String message) {
        // 发送给灯
        if ("mid".equals(type)) {
            MqttClient client = clientMap.get("type");
            try {
                if (!client.isConnected()) {
                    client.connect(); // 重新连接
                    client.subscribe("/gw/#");
                }
                JSONObject object = JSONObject.parse("{\"sw\":1,\"ctrlType\":1,\"commander\":1,\"ld\":1,\"addr\":\"5000074B\"}");
                object.put("sw", Integer.valueOf(message));
                MqttMessage newMessage = new MqttMessage(object.toString().getBytes());
                newMessage.setQos(0);
                client.publish(topic, newMessage);
            } catch (MqttException e) {

            }
        } else {
            // 发送给平台
            MqttClient client = clientMap.get("type");
            try {
                if (!client.isConnected()) {
                    client.connect(); // 重新连接
                    client.subscribe("/gw/#");
                }
                JSONObject object = JSONObject.parse("{\"sw\":1,\"ctrlType\":1,\"commander\":1,\"ld\":1,\"addr\":\"5000074B\"}");
                object.put("sw", Integer.valueOf(message));
                MqttMessage newMessage = new MqttMessage(object.toString().getBytes());
                newMessage.setQos(0);
                client.publish(topic, newMessage);
            } catch (MqttException e) {

            }

        }
    }
}
