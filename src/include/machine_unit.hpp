#include <MQTTClient.h>
#include <string>
#include <ctime>

using namespace std;

// brokness_detector is specific to node!
#define BROKNESS_DETECTOR_TOPIC "/brokness_detector"
// working status common between all nodes (the whole system is working or not)
#define WORKING_STATUS_END_POINT "/working-status"

namespace manufacuter
{

    typedef enum
    {
        CLIENT_IDEAL,
        CLIENT_BUILT,
        CLIENT_REGISTRED_CALLBACKS,
        CLIENT_CONNECTED,
        CLIENT_SUBSCRIBED,
        CLIENT_RUNNING
    } object_status;

    typedef enum
    {
        ERROR,
        SUCCESS
    } status;

    typedef enum
    {
        WORKING,
        BROKEN,
    } WorkStatus;

    typedef enum
    {
        CONNECTED,
        DISCONNECTED
    } connection_status;

    typedef struct
    {
        string root_name_topic;
        string working_status_endpoint;
        string is_ready_endpoint;
        WorkStatus node_status;
        bool isItReady;
        long accepted_instances;
        long processed_instances;
        long failed_instances;
        void direct_node_status_changed(bool new_value)
        {
            LOG_DEBUG("Node Status " << root_name_topic << " Changed " << (new_value ? "Ready" : "Not Ready"));
            this->isItReady = new_value;
        }
        void working_status(WorkStatus new_status)
        {
            LOG_DEBUG("Node Working Status " << root_name_topic << " Changed " << (new_status ? "Working" : "Not Working"));
            this->node_status = new_status;
        }
    } dispach_node;

    typedef struct
    {
        string root_name_topic;
        string working_status_end_point;
        string brokness_endpoint;
    } root_node;

    typedef enum
    {
        // General states
        BOOTSTRAP_SUCCESS,
        BOOTSTRAP_FAILED,
        BOOTSTRAP_IN_PROGRESS,

        // Error states
        CLIENT_INITIALIZING_ERROR,
        CLIENT_BROKER_CONNECTION_ERROR,
        CLIENT_AUTHENTICATION_ERROR,
        CLIENT_SUBSCRIPTION_ERROR,

        // Success states
        CLIENT_INITIALIZING_SUCCESS,
        CLIENT_BROKER_CONNECTION_SUCCESS,
        CLIENT_AUTHENTICATION_SUCCESS,
        CLIENT_SUBSCRIPTION_SUCCESS
    } bootstrap_state;

    typedef enum {
        STARTED,
        SHUTED_DOWN
    } MachineStartUpStatus;

    class instance_manifacture_contact {
        virtual status build_client() = 0;
        virtual status broker_connect(connection_status *connection_status_out = nullptr) = 0;
        virtual status subscribe_nodes() = 0;
        virtual status register_callbacks(
            MQTTClient_connectionLost *on_connection_lost,
            MQTTClient_messageArrived *on_message_arrvie,
            MQTTClient_deliveryComplete *on_message_delivered) = 0;
        virtual void run_forever(bool const *proccess_status_indicator) = 0;
        virtual status publich_package(const char* full_topic, const char* payload, int payloadlen) = 0;
        virtual bool is_downtime() = 0;
        /**
         * @brief mark system downtime, so it can't do any work as long as @param secs doesn't passed
         * @param secs how much seconds the system is in downtime
         */
        virtual void publish_downtime(unsigned char secs) = 0;

        /**
         * @brief check weather the system is in WORKING status or not
         */
        virtual bool is_system_working() = 0;

        /**
         * @brief update the working status of current machine
         * @param is_working it is an indicator of new status is working
         */
        virtual status update_working_status(bool is_working) = 0;

        /**
         * @brief a note recomeded but open a method to publish message string
         */
        virtual status publish_message(string tpicName, string message) = 0;
        virtual status publish_message(char* tpicName, char* message) = 0;

        /**
         * @brief make a screen shot to the current working status and mark it as previous status
         */
        virtual void mark_status_privious() = 0;

        /**
         * @brief check if there is switch from BROKEN TO WORKING transition
         */
        virtual bool check_switch_f_broken_t_working() = 0;

        /**
         * @brief presist working status context between iterations
         */
        virtual void save_working_status_context() = 0;

        /**
         * @brief instance made event
         */
        virtual void instance_made_event() = 0;

        /**
         * @note
         * + session (making 120 elements) takes 4 * 120
         * ++ cycle (making 6 elements) takes 4 * 6 seconds
         * +++ instance (is the atomic element) takes 4 seconds
         * @brief new session (making 120 elements again), where we need to flash all elements related to previous session
         */
        virtual void start_session() = 0;

        /**
         * @brief new session (making 120 elements again), where we need to flash all elements related to previous session
         */
        virtual void start_cycle() = 0;

        /**
         * @brief the end couter part of start where we need to flash all variables related to session and cycle
         */
        virtual void end_session() = 0;
        virtual void end_cycle() = 0;
    };

    class instance_manifacture : public instance_manifacture_contact
    {

        string manifacture_name;
        string manifacure;
        void _init_defaults(MQTTClient_connectOptions opts = MQTTClient_connectOptions_initializer);

        // borker related identifiers
        string broker_uri;
        string borker_username;
        string broker_password;
        bool is_authenticated;
        int broker_port;
        connection_status connection_broker_status;

        // client instance
        MQTTClient client = nullptr;
        MQTTClient_connectOptions conn_opts;
        object_status current_object_status = CLIENT_IDEAL;

    public:

        // manifacture related identifiers
        string manifacture_id;

        // these member methods needed for buiness logic in the callbacks
        // status indicator
        WorkStatus workingStatus = WORKING; // by default it is not working
        WorkStatus previousWorkStatus = WORKING;
        WorkStatus previousOneShotIterationWorkingStatus = WORKING;
        MachineStartUpStatus startUpStatus = SHUTED_DOWN;

        long workingTime;
        time_t begin_working_at;
        time_t shutdown_at;
        time_t last_downtime;
        long downtime_duration;
        

        // instance manifacturing related identifiers
        long total_instances_made;
        long total_submitted_instances;
        long total_processing_failed_instances;
        long total_processed_instances;
        long total_cycle_made;
        long total_downtime;
        long total_downtime_counts;
        const int max_packages_instances_without_processing = 24; // max instances made without processing before publishing package

        // estimated time for each instance in seconds
        short instance_estimated_time = 5; // seconds


        /**
         * @brief session is a cycle working time where, system need to deliver specific number of elements in our case 120 instance and cycle is 6 elements, system need to deliver 6 elements to the packaging service
         * each packing is cycle
         */
        long total_sessions_machine_live = 0;
        const unsigned int max_elements_by_session = 120;
        long current_count_session = 0;
        long current_cycle_session = 0;

        // current cycle related identifiers
        short instances_made_in_cycle;
        short cycle_number;


        // session related vars
        short cycle_per_session = 0;

        // cycle related vars
        short instance_per_cycle = 0;

        // process nodes
        dispach_node direct_node = {
            "/package_service_1",
            "/status",
            "/isready",
            WORKING,
            0,
            0,
            0,
            0,
        };
        // object status

        // root node (master node)
        root_node root_ = {
            .root_name_topic = "/root",
            .working_status_end_point = WORKING_STATUS_END_POINT,
            .brokness_endpoint = BROKNESS_DETECTOR_TOPIC
        };

    public:
        instance_manifacture(
            const string id, const string &name, const string &manufacture,
            const string &broker_uri, const int &broker_port,
            const string &broker_username, const string &broker_password);

        instance_manifacture(const string &id, const string &name, const string &manufacture,
                             const string &broker_uri, const int &broker_port);

        instance_manifacture(const string &id, const string &name, const string &manufacture,
                             const string &broker_uri, const int &broker_port, MQTTClient_connectOptions conn_opts);
        ~instance_manifacture();

        status build_client() override;
        status broker_connect(connection_status *connection_status_out = nullptr) override;
        status subscribe_nodes() override;
        status register_callbacks(
            MQTTClient_connectionLost *on_connection_lost,
            MQTTClient_messageArrived *on_message_arrvie,
            MQTTClient_deliveryComplete *on_message_delivered) override;
        void run_forever(bool const *process_status_indicator) override;
        status publich_package(const char* full_topic, const char* payload, int payloadlen) override;
        bool is_downtime() override;
        void publish_downtime(unsigned char) override;
        bool is_system_working() override;
        status update_working_status(bool is_working) override;
        status publish_message(string topicName, string message) override;
        status publish_message(char* tpicName, char* message) override;
        void mark_status_privious();
        bool check_switch_f_broken_t_working();
        void save_working_status_context();
        void instance_made_event();
        void start_session();
        void start_cycle();
        void end_session();
        void end_cycle();
    };

} // namespace manifacuter
