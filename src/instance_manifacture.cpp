#include <string>
#include <ctime>
#include <MQTTClient.h>
#include <thread>
#include <chrono>
#include <iostream>
#include "ess_utiles.h"
#include "./include/machine_unit.hpp"

using namespace std;
using namespace manufacuter;

instance_manifacture::instance_manifacture(
    const string id, const string &name, const string &manufacture,
    const string &broker_uri, const int &broker_port,
    const string &broker_username, const string &broker_password)
{
    // current manifacture station identifiers
    this->manifacture_id = id;
    this->manifacture_name = name;
    this->manifacure = manufacture;

    // connection to broker identifiers
    this->broker_uri = broker_uri;
    this->broker_port = broker_port;
    this->borker_username = broker_username;
    this->broker_password = broker_password;
    this->is_authenticated = true;
    this->workingStatus = WORKING;
    this->connection_broker_status = DISCONNECTED;
    _init_defaults();
    // init the missing option of broker
    this->conn_opts.username = this->borker_username.c_str();
    this->conn_opts.password = this->broker_password.c_str();
};

instance_manifacture::instance_manifacture(const string &id, const string &name, const string &manufacture,
                                           const string &broker_uri, const int &broker_port)
{
    // current manifacture station identifiers
    this->manifacture_id = id;
    this->manifacture_name = name;
    this->manifacure = manufacture;

    // connection to broker identifiers
    this->broker_uri = broker_uri;
    this->broker_port = broker_port;
    this->is_authenticated = false;
    this->workingStatus = WORKING;
    this->connection_broker_status = DISCONNECTED;
    _init_defaults();
};

status instance_manifacture::build_client()
{
    int rc;
    string full_uri = this->broker_uri + ":" + to_string(this->broker_port);
    if ((rc = MQTTClient_create(&this->client, full_uri.c_str(), this->manifacture_id.c_str(),
                                MQTTCLIENT_PERSISTENCE_NONE, NULL)) != MQTTCLIENT_SUCCESS)
    {
        return ERROR;
    }
    else
    {
        this->current_object_status = CLIENT_BUILT;
        LOG_INFO("MQTT Client Built Successfully with ID: " << this->manifacture_id);
        return SUCCESS;
    }
}

status instance_manifacture::broker_connect(connection_status *connection_status_out)
{
    int rc;
    if ((rc = MQTTClient_connect(this->client, &this->conn_opts)) != MQTTCLIENT_SUCCESS)
    {
        this->connection_broker_status = DISCONNECTED;
        if (connection_status_out != nullptr)
        {
            *connection_status_out = DISCONNECTED;
        }
        return ERROR;
    }
    else
    {
        this->connection_broker_status = CONNECTED;
        if (connection_status_out != nullptr)
        {
            *connection_status_out = CONNECTED;
        }
        this->current_object_status = CLIENT_CONNECTED;
        LOG_INFO("Connected to Broker at: " << this->broker_uri << ":" << this->broker_port);
        return SUCCESS;
    }
}

status instance_manifacture::subscribe_nodes()
{
    int rc;

    // subscribe to working_status_end_point endpoint which expect 1 or 0 where 1 => working, 0 => notworking
    if ((rc = MQTTClient_subscribe(this->client, this->root_.working_status_end_point.c_str(), 1)) != MQTTCLIENT_SUCCESS)
    {
        return ERROR;
    }

    // subscribe to brokness endpoint which expect number indicate how many seconds the system need to be shutdown
    if ((rc = MQTTClient_subscribe(this->client, this->root_.brokness_endpoint.c_str(), 1)) != MQTTCLIENT_SUCCESS)
    {
        return ERROR;
    }

    // subscribe to all endpoints under the root topic
    if ((rc = MQTTClient_subscribe(this->client, (this->direct_node.root_name_topic + "/#").c_str(), 1)) != MQTTCLIENT_SUCCESS)
    {
        return ERROR;
    }
    else
    {
        LOG_INFO("Subscribed to node at topic: " << this->direct_node.root_name_topic + "/#");
        this->current_object_status = CLIENT_SUBSCRIBED;
        return SUCCESS;
    }
}

void instance_manifacture::run_forever(bool const *proccess_status_indicator)
{
    if(this->current_object_status != CLIENT_SUBSCRIBED) {
        LOG_WARN("Client is not fully setup to run forever. Current status: " << this->current_object_status);
    }
    this->current_object_status = CLIENT_RUNNING;
    while (*proccess_status_indicator)
    {
        const bool working_status_sync_are_we_down = this->last_downtime > time(nullptr);
        /**
         * @brief ensure working status is alwayse synced with the last_downtime!
         */
        if(working_status_sync_are_we_down && this->workingStatus == WORKING) {
            /**
             * @brief we are down update the working status to broken!
             */
            LOG_DEBUG("SYSTEM IS DOWN FOR " << this->last_downtime - time(nullptr));
            this->previousWorkStatus = WORKING;
            this->workingStatus = BROKEN;
        }else if(!working_status_sync_are_we_down && this->workingStatus == BROKEN) {
            /**
             * @brief we are down update the working status to broken!
             */
            LOG_DEBUG("SYSTEM IS DOWN FOR " << this->last_downtime - time(nullptr));
            this->previousWorkStatus = BROKEN;
            this->workingStatus = WORKING;
        }
        MQTTClient_yield();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    LOG_INFO("Proccing to shutdown the client...");
}


void instance_manifacture::_init_defaults(MQTTClient_connectOptions opts)
{

    // instance manifacturing related identifiers
    this->total_instances_made = 0;
    this->total_submitted_instances = 0;
    this->total_processing_failed_instances = 0;
    this->total_processed_instances = 0;
    this->total_cycle_made = 0;

    // context saver identifers TODO

    // status indicator
    WorkStatus workingStatus = WORKING; // by default the system is not working!
    long workingTime = 0;
    time_t begin_working_at = 0;
    time_t shutdown_at = 0;
    time_t last_downtime = 0;

    // MQTT Client Options
    this->conn_opts = opts;
    this->conn_opts.keepAliveInterval = 20;
    this->conn_opts.cleansession = 1;
}

// buiness logic static methods
status instance_manifacture::register_callbacks(
    MQTTClient_connectionLost *on_connection_lost,
    MQTTClient_messageArrived *on_message_arrvie,
    MQTTClient_deliveryComplete *on_message_delivered)
{
    int rc;
    if ((rc = MQTTClient_setCallbacks(this->client, NULL, on_connection_lost, on_message_arrvie, on_message_delivered) != MQTTCLIENT_SUCCESS))
    {
        return ERROR;
    }
    else
    {
        this->current_object_status = CLIENT_REGISTRED_CALLBACKS;
        LOG_INFO("Callbacks Registred Successfully!");
        return SUCCESS;
    }
}

instance_manifacture::~instance_manifacture()
{
    if (this->client != nullptr)
    {
        if(this->connection_broker_status == CONNECTED) {
            MQTTClient_disconnect(this->client, 10000);
            LOG_INFO("MQTT Client Disconnected Successfully!");
        }
        if(this->current_object_status >= CLIENT_SUBSCRIBED) {
            MQTTClient_unsubscribe(this->client, (this->direct_node.root_name_topic + "/#").c_str());
            LOG_INFO("MQTT Client Unsubscribed Successfully!");
        }

        if(this->current_object_status >= CLIENT_BUILT) {
            LOG_INFO("MQTT Client Destroyed Successfully!");
            MQTTClient_destroy(&this->client);
        }
        LOG_INFO("Instance Manifacture with ID: " << this->manifacture_id << " has been cleaned up.");
        LOG_INFO("Total Instances Made: " << this->total_instances_made);
        LOG_INFO("Shutdown complete.");
    }
}

status instance_manifacture::publich_package(const char *full_topic, const char *payload, int payloadlen)
{
    if (this->instances_made_in_cycle >= 6 && this->direct_node.isItReady) {
        if (MQTTClient_publish(this->client, full_topic, payloadlen, payload, 1, false, NULL) == MQTTCLIENT_SUCCESS)
        {
            LOG_INFO("Published package to topic: " << full_topic << " with payload length: " << payloadlen);
            // reset the instances made in cycle
            this->instances_made_in_cycle -= 6;
            return SUCCESS;
        }
    }

    if (this->instances_made_in_cycle >= 6 && !this->direct_node.isItReady) {
        LOG_WARN("Node is not ready to receive packages at topic: " << full_topic);
    }

    return ERROR;
}

bool instance_manifacture::is_downtime()
{
    return this->workingStatus == BROKEN;
}

/**
 * @note secs is byte 2^8 = 255 second max
 */
void instance_manifacture::publish_downtime(unsigned char secs) {
    /**
     * @brief update the last_downtime and the main looper will take care of the working status state and the onshot vars!
     */
    this->last_downtime = time(nullptr) + secs;
}

bool instance_manifacture::is_system_working() {
    return this->startUpStatus == STARTED;
}

status instance_manifacture::update_working_status(bool is_working) {
    is_working ? this->startUpStatus = STARTED : this->startUpStatus = SHUTED_DOWN;
    return SUCCESS;
};

status instance_manifacture::publish_message(char*topicName, char *message) {
    return this->publish_message(string(topicName), string(message));
}

status instance_manifacture::publish_message(string topicName, string message) {
    if (MQTTClient_publish(
            this->client,
            topicName.c_str(),
            message.length(),
            message.c_str(),
            1,
            false,
            nullptr) == MQTTCLIENT_SUCCESS)
    {
        return SUCCESS;
    }
    return ERROR;
}

void instance_manifacture::mark_status_privious() {
    this->previousWorkStatus = this->workingStatus;
}

bool instance_manifacture::check_switch_f_broken_t_working() {
    return this->previousOneShotIterationWorkingStatus == BROKEN && this->workingStatus == WORKING;
}

void instance_manifacture::save_working_status_context() {
    /**
     * @brief save current wroking status
     */
    this->previousOneShotIterationWorkingStatus = this->workingStatus;
}

void instance_manifacture::instance_made_event() {
    this->total_instances_made++;
    this->instances_made_in_cycle++;
    this->instance_per_cycle++;
    MQTTClient_publish(this->client, ("/" + this->manifacture_id + "/instance").c_str(), to_string(this->instance_per_cycle).length(), to_string(this->instance_per_cycle).c_str(), 0, false, NULL);
    LOG_INFO("Instance Published " << this->instances_made_in_cycle);
    if(this->instances_made_in_cycle == 6) {
        this->end_cycle();
        this->start_cycle();
    }
}

void instance_manifacture::start_session() {
    this->current_count_session++;
    this->cycle_per_session = 0;
}

void instance_manifacture::start_cycle() {
    this->current_cycle_session++;
    this->cycle_per_session++;
}

void instance_manifacture::end_session() {
    this->cycle_per_session = 0;
}

void instance_manifacture::end_cycle() {
    // minimum quality of service
    MQTTClient_publish(this->client, ("/" + this->manifacture_id + "/cycle").c_str(), to_string(this->cycle_per_session).length(), to_string(this->cycle_per_session).c_str(), 0, false, NULL);
    this->instance_per_cycle = 0;
    this->instances_made_in_cycle = 0;
}