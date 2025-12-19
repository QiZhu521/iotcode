package com.qizhu.iot.mqtt.callback;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.qizhu.iot.mqtt.listener.MqttListener;
import com.qizhu.iot.utils.CRCUtil;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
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
        GATEWAY_MAPPING.put("C10104073916", "0D0103092304");
        GATEWAY_MAPPING.put("C10104073912", "0D0103092304");
    }


    @Override
    public void connectionLost(Throwable throwable) {

    }

    @Override
    public void messageArrived(String topic, MqttMessage mqttMessage) throws Exception {
        String[] split = topic.split("/");
        log.info("平台消息 topic:{},payload:{}", topic, mqttMessage);
        String addr = split[split.length - 1];
        if ("wzr".equals(addr)) {
            weiziran(topic, mqttMessage);
        } else if ("lx".equals(addr)) {
            liangxin(topic, mqttMessage);
        } else {
            huapuzhiyun(topic, mqttMessage);
        }
    }


    private static Integer num = 0;

    private void liangxin(String topic, MqttMessage mqttMessage) throws MqttException {
        MqttClient lxClient = MqttListener.clientMap.get("lx");
        try {

            String[] split = topic.split("/");
            String addr = split[2];
            String s = new String(mqttMessage.getPayload());
            JSONArray array = JSONArray.parseArray(s);
            JSONObject jsonObject = array.getJSONObject(0);
            String value = jsonObject.getString("value");
            // 拿到值 判断开关
            num = num + 1;
            int length = num.toString().length();
            String numStr = num.toString();
            for (int i = 0; i < 9 - length; i++) {
                numStr = "0" + numStr;
            }
            if ("0".equals(value)) {
                // 00077886:fd07001a0165040001FF00F627,2024-11-19 20:36:31
                // 处理命令
                String param = "fd07001a01" + addr + "040001FF00";
                String crc = CRCUtil.getCRC(param);
                param = param + crc;
                LocalDateTime now = LocalDateTime.now();
                String format = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").format(now);
                // 组装命令
                numStr = numStr + ":" + param + "," + format;
                MqttMessage replyMessage = new MqttMessage(numStr.getBytes());
                replyMessage.setQos(1);
                String replyTopic = "LN/DZCloud/NDB5E/WriteData/861397079529507000";
                lxClient.publish(replyTopic, replyMessage);
            } else if ("1".equals(value)) {
                // 00077884:fd07001a016504000100FFF797,2024-11-19 20:36:15
                String param = "fd07001a01" + addr + "04000100FF";
                String crc = CRCUtil.getCRC(param);
                param = param + crc;
                LocalDateTime now = LocalDateTime.now();
                String format = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").format(now);
                // 组装命令
                numStr = numStr + ":" + param + "," + format;
                MqttMessage replyMessage = new MqttMessage(numStr.getBytes());
                replyMessage.setQos(1);
                String replyTopic = "LN/DZCloud/NDB5E/WriteData/861397079529507000";
                lxClient.publish(replyTopic, replyMessage);
            }
        } catch (Exception e) {
            if (!client.isConnected()) {
                client.connect();
                String[] topics = {"LN/DZCloud/NDB5E/DataChange/861397079529507000"};
                client.subscribe(topics);
            }
            log.error(
                    "良信转发异常{}",e.getMessage()
            );
        }
    }


    public void huapuzhiyun(String topic, MqttMessage mqttMessage) throws Exception {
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
            log.error("华普智云平台下发消息出现异常:{}", e.getMessage());
        }
    }

    public void weiziran(String topic, MqttMessage mqttMessage) throws Exception {
        String sendTopic = "v5/%s/gateway/rpc";
        try {
            log.info("平台消息 topic:{},payload:{}", topic, mqttMessage);
            String[] split = topic.split("/");
            String addr = split[2];
            String s = new String(mqttMessage.getPayload());
            JSONArray parse = JSONArray.parse(s);
            JSONObject jsonObject = parse.getJSONObject(0);
            String id = jsonObject.getString("id");
            String value = jsonObject.getString("value");
            if ("ld".equals(id)) {
                log.info("进入亮度调整");
                String replyPayload = "{\n" +
                        "\"device\": \"%s\",\n" +
                        "\"data\": {\n" +
                        "    \"id\": 1,\n" +
                        "    \"method\": \"unicast\",\n" +
                        "    \"params\": {\n" +
                        "        \"cmd\": \"set\",\n" +
                        "        \"aia\": {\n" +
                        "            \"await\": 0\n" +
                        "        },\n" +
                        "        \"args\": {\n" +
                        "            \"dp\": {\n" +
                        "                \"duty0\": %s\n" +
                        "            }\n" +
                        "        }\n" +
                        "    }\n" +
                        "}\n" +
                        "}";
                String replyMessageStr = String.format(replyPayload, addr, Integer.parseInt(value));
                MqttMessage mqttMessage1 = new MqttMessage(replyMessageStr.getBytes());
                mqttMessage1.setQos(1);
                MqttClient mid = MqttListener.clientMap.get("mid");
                if (!mid.isConnected()) {
                    mid.connect();
                    mid.subscribe("v5/#");
                }

                mid.publish(String.format(sendTopic, GATEWAY_MAPPING.get(addr)), mqttMessage1);
            } else {
                String replyPayload = "{\n" +
                        "\"device\": \"%s\",\n" +
                        "\"data\": {\n" +
                        "    \"id\": 1,\n" +
                        "    \"method\": \"unicast\",\n" +
                        "    \"params\": {\n" +
                        "        \"cmd\": \"set\",\n" +
                        "        \"aia\": {\n" +
                        "            \"await\": 0\n" +
                        "        },\n" +
                        "        \"args\": {\n" +
                        "            \"dp\": {\n" +
                        "                \"pa0\": %s\n" +
                        "            }\n" +
                        "        }\n" +
                        "    }\n" +
                        "}\n" +
                        "}";
                String replyMessageStr = String.format(replyPayload, addr, Integer.parseInt(value));
                MqttMessage mqttMessage1 = new MqttMessage(replyMessageStr.getBytes());
                mqttMessage1.setQos(1);
                MqttClient mid = MqttListener.clientMap.get("mid");
                if (!mid.isConnected()) {
                    mid.connect();
                    mid.subscribe("v5/#");
                }
                mid.publish(String.format(sendTopic, GATEWAY_MAPPING.get(addr)), mqttMessage1);
            }

        } catch (Exception e) {
            if (!client.isConnected()) {
                client.connect(); // 重新连接
                client.subscribe("/38/#");
            }
            log.error("微自然平台下发消息出现异常:{}", e.getMessage());
        }
    }

    // 处理良信

    @Override
    public void deliveryComplete(IMqttDeliveryToken iMqttDeliveryToken) {

    }
}
