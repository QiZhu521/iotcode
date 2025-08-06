package com.qizhu.iot.mqtt.callback;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.qizhu.iot.mqtt.listener.MqttListener;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashMap;

/**
 * 平台监听器
 */
public class MqttIotCallBackHandler implements org.eclipse.paho.client.mqttv3.MqttCallback {

    private static final Logger log = LoggerFactory.getLogger(MqttIotCallBackHandler.class);

    private MqttClient client;


    public MqttIotCallBackHandler(MqttClient client) {
        this.client = client;
    }

    private static HashMap<String, String> GATEWAY_MAPPING = new HashMap<>();

    static {
        GATEWAY_MAPPING.put("000014CE", "gw000100101184");
        GATEWAY_MAPPING.put("000014DE", "gw000100101184");
        GATEWAY_MAPPING.put("000014DA", "gw000100101184");
        GATEWAY_MAPPING.put("000014CC", "gw000100101184");
        GATEWAY_MAPPING.put("000014B9", "gw000100101184");
        GATEWAY_MAPPING.put("000014EA", "gw000100101184");
        GATEWAY_MAPPING.put("000014E3", "gw000100101184");
        GATEWAY_MAPPING.put("000014EB", "gw000100101184");
        GATEWAY_MAPPING.put("000014EE", "gw000100101184");
        GATEWAY_MAPPING.put("5000074B", "gw000100101085");
        GATEWAY_MAPPING.put("50000752", "gw000100101085");
    }


    @Override
    public void connectionLost(Throwable throwable) {

    }

    @Override
    public void messageArrived(String topic, MqttMessage mqttMessage) throws Exception {
        String sendTopic = "/gw/ctr/%s";
        try {
            log.info("平台消息 topic:{},payload:{}", topic, mqttMessage);
            String[] split = topic.split("/");
            String addr = split[2];
            String s = new String(mqttMessage.getPayload());
            if (topic.contains("function")) {
                JSONArray parse = JSONArray.parse(s);
                JSONObject jsonObject = parse.getJSONObject(0);
                String id = jsonObject.getString("id");
                String value = jsonObject.getString("value");
                if ("ld".equals(id)) {
                    String replyPayload = "{\"sw\":1,\"ctrlType\":1,\"commander\":1,\"ld\":%s,\"addr\":\"%s\"}";
                    String replyMessageStr = String.format(replyPayload, Integer.parseInt(value), addr);
                    MqttMessage mqttMessage1 = new MqttMessage(replyMessageStr.getBytes());
                    mqttMessage1.setQos(1);
                    MqttClient mid = MqttListener.clientMap.get("mid");
                    if (!mid.isConnected()) {
                        mid.connect();
                        mid.subscribe("/sw/#");
                    }

                    mid.publish(String.format(sendTopic, GATEWAY_MAPPING.get(addr)), mqttMessage1);
                } else {
                    String replyPayload = "{\"sw\":%s,\"ctrlType\":1,\"commander\":1,\"ld\":99,\"addr\":\"%s\"}";
                    String replyMessageStr = String.format(replyPayload, Integer.parseInt(value), addr);
                    MqttMessage mqttMessage1 = new MqttMessage(replyMessageStr.getBytes());
                    mqttMessage1.setQos(1);
                    MqttClient mid = MqttListener.clientMap.get("mid");
                    if (!mid.isConnected()) {
                        mid.connect();
                        mid.subscribe("/sw/#");
                    }
                    mid.publish(String.format(sendTopic, GATEWAY_MAPPING.get(addr)), mqttMessage1);
                }
            }

        } catch (Exception e) {
            if (!client.isConnected()) {
                client.connect(); // 重新连接
                client.subscribe("/37/#");
            }
            log.info("平台下发消息出现异常:{}", e.getMessage());
        }
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken iMqttDeliveryToken) {

    }
}
