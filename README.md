# Abstraction
System Automation is on of the most important concepts in the industry word, Controlling working status (start up, shutdown) of system, Insure synchronization between system components, Test system brokness is the core idea of this project. impomenetation base in mqtt which ensure the system works in realtime manner even though 
it not fully realtime protocl (semi realtime).

## Technologies
 * [C++](https://cpp.dev)
 * [Make](https://make.dev)
 * [MQTT](https://wikipidia.com?q=mqtt)
## Setup
running the project is straightforware, but you need
* MQTT (mosquitto or only other service running locally or in the cloud)
* make c/cpp build tool
* cpp gnu compiler
* linux (we are uing paho mqtt) .so which compatible with linux only
```bash
git clone current_repo
cd current_repo
make run # this will build and run the current project
```
## MQTT topics
working with mqtt
<table boder width='100%'>
<thead>
<tr>
<th>
topic
</th>
<th>
values
</th>
<th>
description
</th>
</tr>
</thead>
<tbody>
<tr>
<td>
/working-status
</td>
<td>
1 or -1
</td>
<td>
<ul>
<li>
1 => start system
</li>
<li>
-1 => stop system 
</li>
</td>
</tr>
<tr>
<td>
/package_service_1/status
</td>
<td>
1 or 0
</td>
<td>
<ul>
<li>
 1 => ready to get work
</li>
<li>
 0 => not ready 
</li>
</td>
</tr>
<tr>
<td>
/brokness_detector
</td>
<td>
number
</td>
<td>
<ul>
<li>
    number of seconds the system is down
</li>
</td>
</tr>
</tbody>
</table> 

