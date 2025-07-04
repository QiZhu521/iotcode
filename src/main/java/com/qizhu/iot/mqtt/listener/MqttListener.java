package com.qizhu.iot.mqtt.listener;

import com.alibaba.fastjson2.JSONObject;
import com.qizhu.iot.mqtt.callback.MqttCallbackHandler;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;

@Component
public class MqttListener {

    private MqttClient client;


    @PostConstruct
    public void init() throws MqttException {
        String clientId = System.currentTimeMillis() + "";
        client = new MqttClient("tcp://110.42.205.221:1883", clientId, new MemoryPersistence());
        MqttConnectOptions options = getMqttConnectOptions();
        client.setCallback(new MqttCallbackHandler(client));
        client.connect(options);
        client.subscribe("/gw/#");
        client.subscribe("/down/gw/#");
        client.subscribe("/test/#");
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


    public void send(String topic, String message) {
        try {
            if (!client.isConnected()) {
                client.connect(); // 重新连接
            }
            JSONObject object = new JSONObject();
            object.put("success", "true");
            MqttMessage newMessage = new MqttMessage(object.toString().getBytes());
            newMessage.setQos(1);
            client.publish(topic, newMessage);
        } catch (MqttException e) {

        }
    }
}
