package com.qizhu.iot.mqtt.callback;

import com.alibaba.fastjson2.JSONObject;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;

import java.lang.reflect.Array;
import java.util.Arrays;

public class MqttCallbackHandler implements org.eclipse.paho.client.mqttv3.MqttCallback {

    private MqttClient client;

    public MqttCallbackHandler(MqttClient client) {
        this.client = client;
    }

    @Override
    public void connectionLost(Throwable cause) {
        // 处理连接丢失
//        try {
//            client.connect();
//        } catch (MqttException e) {
//            throw new RuntimeException(e);
//        }
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) throws Exception {
        System.out.println("topic = " + topic);
        System.out.println("message = " + message);
        try {
            if (!client.isConnected()) {
                client.connect(); // 重新连接
            }
//            JSONObject object = new JSONObject();
//            object.put("success", "true");
//            MqttMessage newMessage = new MqttMessage(object.toString().getBytes());
//            newMessage.setQos(1);
//            String newTopic = "/iot/1";
//            client.publish(newTopic, newMessage);
            String[] split = Arrays.stream(topic.split("/")).filter(s -> !s.isEmpty()).toArray(String[]::new);
            if (!"down".equals(split[0])) {
                // 上报的消息
                switch (split[1]) {
                    case "dev": {  // 设备状态上报
                        System.out.println("dev");
                        break;
                    }
                    case "state": { // 网关状态上报
                        System.out.println("state");
                        break;
                    }
                    case "sensor": {
                        System.out.println("sensor");
                        break;
                    }
                    case "report": {
                        System.out.println("report");
                        break;
                    }
                    case "alarm": {
                        System.out.println("alarm");
                        break;
                    }
                    default: {
                        System.out.println("hp4g");
                        break;
                    }
                }
            } else {
                // 下发的消息
                switch (split[2]) {
                    case "sync": { // 平台同步设备到网关
                        System.out.println("dev");
                        break;
                    }
                    case "ctr": { // 单灯
                        /**
                         * {
                         *     "sw": 0, // 开1关0
                         *     "ctrlType": 1, // 控制类型
                         *     "commander": 1,// 平台类型
                         *     "ld": 6,// 亮度1-100
                         *     "addr": "000013A8"// 设备mac
                         * }
                         */
                        System.out.println("ctr");
                        break;
                    }
                    case "group": { // 组控
                        /**
                         * {
                         *     "sw": 1, //开1关0
                         *     "groupId": "1874767145574768641", 组id
                         *     "commander": 1,
                         *     "ld": 34 // 亮度 1~100
                         * }
                         */
                        System.out.println("group");
                        break;
                    }
                    case "broadcast": { // 情景下发
                        /**
                         * {
                         *     "ctrlType": 7,// 控制类型
                         *     "commander": 1,
                         *     "profileId": "1874766501921071106" //情景id
                         * }
                         */
                        System.out.println("group");
                        send("/gw/group", "{\n" +
                                "                             \"ctrlType\": 7,// 控制类型\n" +
                                "                             \"commander\": 1,\n" +
                                "                             \"profileId\": \"1874766501921071106\" //情景id\n" +
                                "                         }");
                        break;
                    }
                }
            }
        } catch (MqttException e) {
            System.out.println("e.getMessage() = " + e.getMessage());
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
            if (!client.isConnected()) {
                client.connect(); // 重新连接
            }
            JSONObject object = new JSONObject();
            object.put("success", "true");
            MqttMessage newMessage = new MqttMessage(message.getBytes());
            newMessage.setQos(0);
            System.out.println("topic = " + topic);
            System.out.println("message = " + message);
            client.publish(topic, newMessage);
        } catch (MqttException e) {

        }
    }

}