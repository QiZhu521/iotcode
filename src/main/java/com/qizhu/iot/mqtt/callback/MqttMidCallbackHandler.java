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
        String[] split = Arrays.stream(topic.split("/")).filter(s -> !s.isEmpty()).toArray(String[]::new);
        if (split[0].equals("v5")) {// 网关状态上报
            weiziranPLC(topic, message);
        } else if (split[0].equals("gw")) {
            huapuzhiyun(topic, message);
        }
    }

    public void huapuzhiyun(String topic, MqttMessage message) throws Exception {
//        System.out.println("设备上报huapuzhiyun  topic = " + topic);
//        System.out.println("设备上报huapuzhiyun  message = " + message);
        String[] split = Arrays.stream(topic.split("/")).filter(s -> !s.isEmpty()).toArray(String[]::new);
        try {
            if (!midClient.isConnected()) {
                midClient.connect(); // 重新连接
                midClient.subscribe("/gw/#");
            }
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
                            Integer onlineState = jsonObject.getInteger("onlineState");
                            String replyTopic = String.format("/13/%s/property/post", addr);
                            JSONArray objects = new JSONArray();
                            JSONObject ldMessage = new JSONObject();
                            JSONObject swMessage = new JSONObject();
                            JSONObject onlineStateMessage = new JSONObject();
                            ldMessage.put("id", "ld");
                            ldMessage.put("value", ld);
                            swMessage.put("id", "sw");
                            swMessage.put("value", sw);
                            onlineStateMessage.put("id", "onlineState");
                            onlineStateMessage.put("value", onlineState);
                            objects.add(ldMessage);
                            objects.add(swMessage);
                            objects.add(onlineStateMessage);
                            MqttClient iot = MqttListener.clientMap.get("iot");
                            if (!iot.isConnected()) {
                                iot.connect();
                                iot.subscribe("/13/#");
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
                                Integer onlineState = dev.getInteger("onlineState");
                                String replyTopic = String.format("/13/%s/property/post", addr);
                                JSONArray objects = new JSONArray();
                                JSONObject ldMessage = new JSONObject();
                                JSONObject swMessage = new JSONObject();
                                JSONObject onlineStateMessage = new JSONObject();
                                ldMessage.put("id", "ld");
                                ldMessage.put("value", ld);
                                swMessage.put("id", "sw");
                                swMessage.put("value", sw);
                                onlineStateMessage.put("id", "onlineState");
                                onlineStateMessage.put("value", onlineState);
                                objects.add(ldMessage);
                                objects.add(onlineStateMessage);
                                objects.add(swMessage);
                                MqttClient iot = MqttListener.clientMap.get("iot");
                                if (!iot.isConnected()) {
                                    iot.connect();
                                    iot.subscribe("/13/#");
                                }
                                MqttMessage replyMessage = new MqttMessage(objects.toJSONString().getBytes());
                                replyMessage.setQos(1);
                                iot.publish(replyTopic, replyMessage);
                            }
                        }
//                        System.out.println(message);
                        break;
                    }
                    case "state": { // 网关状态上报
//                        System.out.println(message);
                        break;
                    }
                    case "report": { // 网关状态上报
//                        System.out.println(message);
                        String payload = new String(message.getPayload());
                        JSONObject object = JSONObject.parse(payload);
                        JSONArray devs = object.getJSONArray("reportDataList");

                        for (int i = 0; i < devs.size(); i++) {
                            JSONObject dev = devs.getJSONObject(i);
                            String addr = dev.getString("addr");
                            String jsonStr = dev.getString("jsonData");
                            JSONObject jsonData = JSONObject.parse(jsonStr);
                            String sw = jsonData.getString("sw");
                            String ld = jsonData.getString("ld");
                            String sp1 = jsonData.getString("sp1");
                            String sp2 = jsonData.getString("sp2");
                            String sp3 = jsonData.getString("sp3");


                            String replyTopic = String.format("/13/%s/property/post", addr);
                            JSONArray objects = new JSONArray();
                            JSONObject ldMessage = new JSONObject();
                            JSONObject swMessage = new JSONObject();
                            JSONObject voltageMessage = new JSONObject();
                            JSONObject electricCurrentMessage = new JSONObject();
                            JSONObject powerLevelMessage = new JSONObject();
                            ldMessage.put("id", "ld");
                            ldMessage.put("value", ld);
                            swMessage.put("id", "sw");
                            swMessage.put("value", sw);
                            voltageMessage.put("id", "voltage");
                            voltageMessage.put("value", sp1);
                            electricCurrentMessage.put("id", "electricCurrent");
                            electricCurrentMessage.put("value", sp2);
                            powerLevelMessage.put("id", "powerLevel");
                            powerLevelMessage.put("value", sp3);
                            objects.add(ldMessage);
                            objects.add(swMessage);
                            objects.add(voltageMessage);
                            objects.add(electricCurrentMessage);
                            objects.add(powerLevelMessage);
                            MqttClient iot = MqttListener.clientMap.get("iot");
                            if (!iot.isConnected()) {
                                iot.connect();
                                iot.subscribe("/13/#");
                            }
                            MqttMessage replyMessage = new MqttMessage(objects.toJSONString().getBytes());
                            replyMessage.setQos(1);
                            iot.publish(replyTopic, replyMessage);
                        }
                        break;
                    }
                    case "sensor": {
//                        System.out.println(message);
                        String payload = new String(message.getPayload());
                        JSONObject object = JSONObject.parse(payload);

                            String addr = object.getString("addr");
                            String sw = object.getString("sw");
                            String peopleCome = object.getString("peopleCome");
                            String lux = object.getString("lux");
                            String replyTopic="";
                            JSONArray objects = new JSONArray();
                            if (peopleCome != null){
                                 replyTopic = String.format("/34/%s/property/post", addr);
                                JSONObject peopleMessage = new JSONObject();
                                peopleMessage.put("id", "peopleCome");
                                peopleMessage.put("value", peopleCome);
                                objects.add(peopleMessage);
                            }else if (lux != null){
                                 replyTopic = String.format("/35/%s/property/post", addr);
                                JSONObject luxMessage = new JSONObject();
                                luxMessage.put("id", "lux");
                                luxMessage.put("value", lux);
                                objects.add(luxMessage);
                            }
                            JSONObject swMessage = new JSONObject();
                            swMessage.put("id", "sw");
                            swMessage.put("value", sw);
                            objects.add(swMessage);

                            MqttClient iot = MqttListener.clientMap.get("iot");
                            if (!iot.isConnected() && peopleCome != null) {
                                iot.connect();
                                iot.subscribe("/34/#");
                            }else if (!iot.isConnected() && lux != null){
                                iot.connect();
                                iot.subscribe("/35/#");
                            }
                            MqttMessage replyMessage = new MqttMessage(objects.toJSONString().getBytes());
                            replyMessage.setQos(1);
                            iot.publish(replyTopic, replyMessage);

                        break;
                    }
                }
            }
        } catch (Exception e) {
            if (!midClient.isConnected()) {
                midClient.connect(); // 重新连接
                String[] array = new String[3];
                array[0] = "/13/#";
                array[1] = "/35/#";
                array[2] = "/34/#";
                midClient.subscribe(array);
            }
            log.info("华普智云 数据上报e.getMessage() = {} ", e.getMessage());
        }
    }

    public void weiziranPLC(String topic, MqttMessage message) throws Exception {
        boolean result = topic.contains("telemetry");
        if (result) {
//            System.out.println("设备上报微自然topic = " + topic);
//            System.out.println("设备上报微自然message = " + message);
//        String[] split = Arrays.stream(topic.split("/")).filter(s -> !s.isEmpty()).toArray(String[]::new);
            try {
                if (!midClient.isConnected()) {
                    midClient.connect(); // 重新连接
                    midClient.subscribe("v5/#");
                }
                // 上报的数据消息
                JSONObject payload = JSONObject.parseObject(new String(message.getPayload()));
                // 获取动态键名（设备MAC地址）
                String deviceKey = payload.keySet().iterator().next();

                // 获取dp对象
                JSONArray deviceArray = payload.getJSONArray(deviceKey);
                JSONObject dpObject = deviceArray.getJSONObject(0).getJSONObject("dp");
                if (dpObject != null) {

                    // 提取目标值
                    Object pa0 = dpObject.get("pa0");
                    Object duty0 = dpObject.get("duty0");
                    Object voltage = dpObject.get("inV");
                    Object electricCurrent = dpObject.get("inI1");
                    Object powerLevel = dpObject.get("inE1");
                    int sw = 0;
                    int ld = 0;
                    int inV = 0;
                    int inI1 = 0;
                    int inE1 = 0;

                    JSONArray objects = new JSONArray();
                    if (pa0 != null) {
                        JSONObject swMessage = new JSONObject();
                        sw = Integer.parseInt(pa0.toString());
                        swMessage.put("id", "sw");
                        swMessage.put("value", sw);
                        objects.add(swMessage);
                    }
                    if (duty0 != null) {
                        JSONObject ldMessage = new JSONObject();
                        ld = Integer.parseInt(duty0.toString());
                        ldMessage.put("id", "ld");
                        ldMessage.put("value", ld);
                        objects.add(ldMessage);
                    }
                    if (voltage != null) {
                        JSONObject inVMessage = new JSONObject();
                        inV = Integer.parseInt(voltage.toString());
                        inVMessage.put("id", "voltage");
                        inVMessage.put("value", inV);
                        objects.add(inVMessage);
                    }
                    if (electricCurrent != null) {
                        inI1 = Integer.parseInt(electricCurrent.toString());
                        JSONObject iniMessage = new JSONObject();
                        iniMessage.put("id", "electricCurrent");
                        iniMessage.put("value", (double)inI1 / 1000);
                        objects.add(iniMessage);
                    }
                    MqttClient iot = MqttListener.clientMap.get("iot");
                    if (!iot.isConnected()) {
                        iot.connect();
                        iot.subscribe("/13/#");
                    }
                    if (powerLevel != null) {
                        if (inI1 != 0){
                            inE1 = Integer.parseInt(powerLevel.toString());
                        }
                        JSONObject ineMessage = new JSONObject();
                        ineMessage.put("id", "powerLevel");
                        ineMessage.put("value",  (double)inE1 / 100);
                        objects.add(ineMessage);
                    }
                    MqttMessage replyMessage = new MqttMessage(objects.toJSONString().getBytes());
                    replyMessage.setQos(1);
                    String replyTopic = String.format("/13/%s/property/post", deviceKey);
                    iot.publish(replyTopic, replyMessage);
                }

            } catch (Exception e) {
                if (!midClient.isConnected()) {
                    midClient.connect(); // 重新连接
                    midClient.subscribe("/v5/#");
                }
                log.info("微自然数据上报e.getMessage() = {} ", e.getMessage());
            }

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
//            System.out.println("topic = " + topic);
//            System.out.println("message = " + message);
            midClient.publish(topic, newMessage);

        } catch (MqttException e) {

        }
    }

}