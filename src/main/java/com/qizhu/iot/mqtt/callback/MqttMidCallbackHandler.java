package com.qizhu.iot.mqtt.callback;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.qizhu.iot.mqtt.listener.MqttListener;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.ObjectUtils;

import java.util.Arrays;
import java.util.HashMap;

/**
 * 设备监听器
 */
public class MqttMidCallbackHandler implements org.eclipse.paho.client.mqttv3.MqttCallback {

    private static final Logger log = LoggerFactory.getLogger(MqttMidCallbackHandler.class);
    private MqttClient midClient;


    public MqttMidCallbackHandler(MqttClient client) {
        this.midClient = client;
    }

    @Override
    public void connectionLost(Throwable cause) {
    }

    /**
     * 大厅灯具
     */
    @Override
    public void messageArrived(String topic, MqttMessage message) throws Exception {
        System.out.println("topic = " + topic);
        System.out.println("message = " + message);
        try {
            if (!midClient.isConnected()) {
                midClient.connect(); // 重新连接
                midClient.subscribe("/gw/#");
            }
            String[] split = Arrays.stream(topic.split("/")).filter(s -> !s.isEmpty()).toArray(String[]::new);
            // 上报的数据消息
            if (true) {
                // 上报的消息
                switch (split[1]) {
                    case "dev": {  // 设备状态上报
                        String payload = new String(message.getPayload());
                        JSONObject object = JSONObject.parse(payload);
                        JSONArray devs = object.getJSONArray("devs");
                        if (ObjectUtils.isEmpty(devs)) {
                            JSONObject jsonObject = object.getJSONObject("dev");
                            if (jsonObject == null) {
                                return;
                            }
                            String addr = jsonObject.getString("addr");
                            String sw = jsonObject.getString("sw");
                            String ld = jsonObject.getString("ld");
                            String replyTopic = String.format("/37/%s/property/post", addr);
                            JSONArray objects = new JSONArray();
                            JSONObject ldMessage = new JSONObject();
                            JSONObject swMessage = new JSONObject();
                            ldMessage.put("id", "ld");
                            ldMessage.put("value", ld);
                            swMessage.put("id", "sw");
                            swMessage.put("value", sw);
                            objects.add(ldMessage);
                            objects.add(swMessage);
                            MqttClient iot = MqttListener.clientMap.get("iot");
                            if (!iot.isConnected()) {
                                iot.connect();
                                iot.subscribe("/37/#");
                            }
                            MqttMessage replyMessage = new MqttMessage(objects.toJSONString().getBytes());
                            replyMessage.setQos(1);
                            iot.publish(replyTopic, replyMessage);
                        } else {
                            for (int i = 0; i < devs.size(); i++) {
                                JSONObject dev = devs.getJSONObject(i);
                                String addr = dev.getString("addr");
                                String sw = dev.getString("sw");
                                String ld = dev.getString("ld");
                                String replyTopic = String.format("/37/%s/property/post", addr);
                                JSONArray objects = new JSONArray();
                                JSONObject ldMessage = new JSONObject();
                                JSONObject swMessage = new JSONObject();
                                ldMessage.put("id", "ld");
                                ldMessage.put("value", ld);
                                swMessage.put("id", "sw");
                                swMessage.put("value", sw);
                                objects.add(ldMessage);
                                objects.add(swMessage);
                                MqttClient iot = MqttListener.clientMap.get("iot");
                                if (!iot.isConnected()) {
                                    iot.connect();
                                    iot.subscribe("/37/#");
                                }
                                MqttMessage replyMessage = new MqttMessage(objects.toJSONString().getBytes());
                                replyMessage.setQos(1);
                                iot.publish(replyTopic, replyMessage);
                            }
                        }
                        System.out.println(message);
                        break;
                    }
                    case "state": { // 网关状态上报
                        System.out.println(message);
                        break;
                    }
                }
            }
        } catch (Exception e) {
            if (!midClient.isConnected()) {
                midClient.connect(); // 重新连接
                midClient.subscribe("/gw/#");
            }
            log.info("e.getMessage() = {} ", e.getMessage());
        }
    }

    @Override
    public void deliveryComplete(org.eclipse.paho.client.mqttv3.IMqttDeliveryToken token) {
        // 处理消息发送完成
    }

    /**
     * 发送消息
     */
    public void send(String topic, String message) {
        try {
            if (!midClient.isConnected()) {
                midClient.connect(); // 重新连接
                midClient.subscribe("/gw/#");
            }
            JSONObject object = new JSONObject();
            object.put("success", "true");
            MqttMessage newMessage = new MqttMessage(message.getBytes());
            newMessage.setQos(0);
            System.out.println("topic = " + topic);
            System.out.println("message = " + message);
            midClient.publish(topic, newMessage);

        } catch (MqttException e) {

        }
    }

}