#include <iostream>
#include <signal.h>
#include <future>
#include <thread>
#include <ess_utiles.h>
#include "MQTTAsync.h"
#include "MQTTProperties.h"
#include "MQTTSubscribeOpts.h"
#include "MQTTReasonCodes.h"
#include "MQTTExportDeclarations.h"
#include <MQTTClient.h>
#include "string.h"
#include "./include/machine_unit.hpp"
#include <memory>

// utils
void ERROR_CHECKR(manufacuter::status stat, const char* msg) {
    if(stat == manufacuter::ERROR) {
        LOG_ERROR(msg);
        exit(EXIT_FAILURE);
    }
}

void WORNING(manufacuter::status stat, const char* msg) {
    if(stat == manufacuter::ERROR) {
        LOG_WARN(msg);
    }
}

atomic<bool*> process_status_indicator = new bool(true);

void shutdown_process(int signum) {
    *process_status_indicator = false;
}

struct pubsub_opts
{
	/* debug app options */
	int publisher;  /* publisher app? */
	int quiet;
	int verbose;
	int tracelevel;
	char* delimiter;
	int maxdatalen;
	/* message options */
	char* message;
	char* filename;
	int stdin_lines;
	int stdlin_complete;
	int null_message;
	/* MQTT options */
	int MQTTVersion;
	char* topic;
	char* clientid;
	int qos;
	int retained;
	char* username;
	char* password;
	char* host;
	char* port;
	char* connection;
	int keepalive;
	/* will options */
	char* will_topic;
	char* will_payload;
	int will_qos;
	int will_retain;
	/* TLS options */
	int insecure;
	char* capath;
	char* cert;
	char* cafile;
	char* key;
	char* keypass;
	char* ciphers;
	char* psk_identity;
	char* psk;
	/* MQTT V5 options */
	int message_expiry;
	struct {
		char *name;
		char *value;
	} user_property;
	/* HTTP proxies */
	char* http_proxy;
	char* https_proxy;
};

#define ADDRESS     "tcp://localhost"
#define PORT        1883
#define CLIENTID    "MQTT_INSTANCES_PRODUCER"
#define TOPIC       "MQTT Examples"
#define PAYLOAD     "Hello World!"
#define QOS         1
#define TIMEOUT     10000L
#define USERNAME    "amino"
#define PASSWORD    "97587890"
#define PACKAGING_MESSAGE "6 instances process packaing"

#define TOTAL_NUMBER_ELEMENTS 120
#define UNIT_PACKAGE 6

// LIST OF TOPIC TO VISUALIZE THE NUMBER OF ELEMENTS
#define START_SYSTEM "START_SYSTEM"
#define PACKET_HAS_MADE "PACKAGE_HAS_MADE"
#define PANNE_HAS_DETECTED "PANNE_HAS_DETECTED"

std::shared_ptr<manufacuter::instance_manifacture> manufactory_instance;

volatile MQTTClient_deliveryToken deliveredtoken;

void delivered(void *context, MQTTClient_deliveryToken dt)
{
    deliveredtoken = dt;
}

int msgarrvd(void *context, char *topicName, int topicLen, MQTTClient_message *message)
{
    /**
     * @note
     * topc /working-status
     * message 1 => start system
     * message -1 => stop system 
     */
    if(strcmp(manufactory_instance->root_.working_status_end_point.c_str(), topicName) == 0) {
        /**
         * @brief change the working status of machine according to payload -1 => not working, 1 => working, zero is indicator of unconsistant payload we don't use it
         */
        char status_ = atoi((char *)message->payload);
        if (status_ == 1)
        {
            manufactory_instance->update_working_status(true);
        }
        else if (status_ == -1)
        {
            manufactory_instance->update_working_status(false);
        }
        else
        {
            LOG_FATAL("Unconsistant new working status!");
        }
    }
    /**
     * @note
     * topc /package_service_1/status
     * message 1 => ready to get work
     * message otherwise => not ready 
     */
    if(strcmp((manufactory_instance->direct_node.root_name_topic + manufactory_instance->direct_node.working_status_endpoint).c_str(), topicName) == 0) {
        LOG_INFO("Message for Direct Node Received Message " + (string((char*) message->payload)));
        bool status = strcmp((char*) message->payload, "1") == 0; // we can put not but no!
        manufactory_instance->direct_node.direct_node_status_changed(status);
    }

    // DOWNTIME LOGIC
    /**
     * @note
     * topc /brokness_detector
     * message number => number of seconds downtime 
     * this will send to /MANUFACTORY_001/brokness_status contains 
     * {
     *  "status": "broken",
     *  "estimatedTime": number
     * }
     */
    if (strcmp(topicName, manufactory_instance->root_.brokness_endpoint.c_str()) == 0)
    {
        unsigned char how_much_seconds_we_will_be_broken = atoi((char *)message->payload);

        manufactory_instance->publish_downtime(how_much_seconds_we_will_be_broken);

        string tpic = "/" + manufactory_instance->manifacture_id + "/brokness_status";

        string message = R"({"status": "broken", "estimatedTime": )" +
                         to_string(how_much_seconds_we_will_be_broken) + R"(})";
        manufactory_instance->publish_message(tpic, message);
        LOG_DEBUG("ISSUE SUBMITTED");
    }

    MQTTClient_freeMessage(&message);
    MQTTClient_free(topicName);
    return 1;
}

void connlost(void *context, char *cause)
{
    LOG_INFO("\nConnection lost\n");
    if (cause)
    	LOG_INFO("cause " << cause);
}

void produice_instances() {

    while (process_status_indicator)
    {
        if(manufactory_instance->check_switch_f_broken_t_working()) {
            string tpic = "/" + manufactory_instance->manifacture_id + "/brokness_status";
            string message = R"({"status": "not broken", "estimatedTime": )"
                             R"("N/A"})";
            manufactory_instance->publish_message(tpic, message);
        }
        // brokness detector shutdown the system for amount of time
        if(manufactory_instance->is_downtime()) {
            LOG_INFO("Production Paused Due to Downtime " + std::to_string(manufactory_instance->last_downtime - std::time(nullptr)) + " seconds remaining.");
            std::this_thread::sleep_for(std::chrono::seconds(5)); // downtime interval checker 5 seconds!
            continue;
        }
        if(!manufactory_instance->is_system_working()) {
            /**
             * @brief the system current not working here!
             */
            LOG_INFO("System is Not Working while some work from the root fired!");
            std::this_thread::sleep_for(std::chrono::seconds(5)); // downtime interval checker 5 seconds!
            continue;
        }

        if(manufactory_instance->instances_made_in_cycle < manufactory_instance->max_packages_instances_without_processing) {

            std::this_thread::sleep_for(std::chrono::seconds(4)); // simulate time taken to produce an instance
            // publish package automatically detect the is the package publishable or not
            manufactory_instance->instance_made_event();
            LOG_INFO("Instances made in current cycle: " << manufactory_instance->instances_made_in_cycle);

        }else {
            LOG_INFO("System Full of Instances Need Process: " << manufactory_instance->instances_made_in_cycle);
            std::this_thread::sleep_for(std::chrono::seconds(2)); // two second and recheck if the status is ready
        }
        manufactory_instance->publich_package((manufactory_instance->direct_node.root_name_topic + "/process").c_str(), PACKAGING_MESSAGE, strlen(PACKAGING_MESSAGE));
        manufactory_instance->save_working_status_context();
    }
    LOG_INFO("Instance production thread shutting down...");
}


int main(int argc, char* argv[]) {
    // init the pointer
    manufactory_instance = std::make_shared<manufacuter::instance_manifacture>(
        "MANUFACTORY_001",
        "Main Manufactory Unit",
        "Amino Labs",
        ADDRESS,
        PORT,
        USERNAME,
        PASSWORD
    );

    LOG_DEBUG(manufactory_instance->workingStatus);

    // register interrupt handler
    // signal(SIGINT, shutdown_process);
    thread producer_thread(produice_instances);

    ERROR_CHECKR(manufactory_instance->build_client(), "Failed to build MQTT Client!");
    ERROR_CHECKR(manufactory_instance->register_callbacks(connlost, msgarrvd, delivered), "Failed to register Callbacks!");
    ERROR_CHECKR(manufactory_instance->broker_connect(nullptr), "Failed to connect to Broker!");
    ERROR_CHECKR(manufactory_instance->subscribe_nodes(), "Failed to subscribe to nodes!");
    manufactory_instance->run_forever(process_status_indicator);
    producer_thread.join();
    LOG_INFO("System Shutdown complete.");

//     // env vars
//     MQTTClient client;
//     MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;
//     conn_opts.username = USERNAME;
//     conn_opts.password = PASSWORD;
//     int rc;
//     // configure
//     // run forever
//     const char* uri = (argc > 1) ? argv[1] : ADDRESS;
//     LOG_INFO("Using server at " << uri);

//     if ((rc = MQTTClient_create(&client, uri, CLIENTID,
//         MQTTCLIENT_PERSISTENCE_NONE, NULL)) != MQTTCLIENT_SUCCESS)
//     {
//         LOG_ERROR("Failed to create client, return code " << rc);
//         rc = EXIT_FAILURE;
//         goto exit;
//     }else {
//         LOG_INFO("Client Created! \n");
//     }

//     if ((rc = MQTTClient_setCallbacks(client, NULL, connlost, msgarrvd, delivered)) != MQTTCLIENT_SUCCESS)
//     {
//         LOG_ERROR("Failed to set callbacks, return code "<< rc);
//         rc = EXIT_FAILURE;
//         goto destroy_exit;
//     }else {
//         LOG_INFO("Callbacks Registred!\n");
//     }

//     conn_opts.keepAliveInterval = 20;
//     conn_opts.cleansession = 1;
//     if ((rc = MQTTClient_connect(client, &conn_opts)) != MQTTCLIENT_SUCCESS)
//     {
//         LOG_ERROR("Failed to connect, return code "<< rc);
//         rc = EXIT_FAILURE;
//         goto destroy_exit;
//     }
//     else
//     {
//         MQTTClient_subscribe(client, START_SYSTEM, 1);
//         LOG_INFO("CONNECTED TO BROKER\n");
//     	char ch = 'B';
//         std::string topic_;
//         std::string message_;
//     	do
//     	{
//             std::cout << "A) Send message" << std::endl << "B) Show menu" << std::endl << "K) Start System" << std::endl << "C) Exits" << std::endl << std::endl << "option: ";
//             std::cin >> ch;
//             std::cin.ignore(std::numeric_limits<std::streamsize>::max(), '\n'); 
//             switch (ch)
//             {
//             case 'A':
//                 std::cout << "Topic Name: ";
//                 std::getline(std::cin, topic_);
//                 std::cout << "Payload Content: ";
//                 std::getline(std::cin, message_);
//                 std::cout << "Message Sent" << std::endl << "------------------------------------" << std::endl;
//                 MQTTClient_publish(client, topic_.c_str(), message_.length(), message_.c_str(), 1, false, NULL);
//                 break;
//             case 'B':
//                 LOG_INFO("Show Menu: " << std::endl);
//                 break;
//             case 'K':
//                 if(is_system_working) {
//                     LOG_FATAL("SYSTEM ALREADY WORKING");
//                 }else {
//                     MQTTClient_publish(client, START_SYSTEM, 3 , "1", 1, false, NULL);
//                 }
//                 break;

//             case 'C':
//                 LOG_WARN("quit and shutdown the client!");
//                 goto main_loop_exit;
//                 break;

//             default:
//                 LOG_WARN("Unknown Option!");
//                 break;
//             }
//             ch = '_';
            
//     	} while (ch!='Q' && ch != 'q');

// main_loop_exit:

//         if ((rc = MQTTClient_unsubscribe(client, TOPIC)) != MQTTCLIENT_SUCCESS)
//         {
//             LOG_ERROR("Failed to unsubscribe, return code "<< rc);
//         	rc = EXIT_FAILURE;
//         }
//     }

//     if ((rc = MQTTClient_disconnect(client, 10000)) != MQTTCLIENT_SUCCESS)
//     {
//     	LOG_INFO("Failed to unsubscribe, return code " << rc);
//     	rc = EXIT_FAILURE;
//     }

//     destroy_exit:
//         MQTTClient_destroy(&client);
//     exit:
//         return rc;

//     return 0;

return 0;
}
