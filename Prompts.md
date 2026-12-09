Prompt: i attached the pdf for my distributed systems project (Practica_SD2627_WaterManagement_Vfinal_EN.pdf). read it and make me a roadmap in markdown, small steps split into phases. im doing it in python. explain stuff before each step because i have to defend all of it at the exam. no pytest, ill just test by running it
Prompt: whats the difference between a monitor and an engine here? why does the station need 2 separate apps
Prompt: what does [project.scripts] actually do in pyproject
Prompt: why cant i just do sock.send(“AUTH#WS2”) and sock.recv() and get the message? why do i need the stx etx thing
Prompt: explain lrc to me like im 5
Prompt: ok write protocol.py with the frames and ack/nack, max 3 retries like the pdf says
Prompt: why StrEnum and not a normal Enum
Prompt: whats @dataclass for, couldnt i just use a dict
Prompt: next step: central socket server, one thread per monitor. first message has to be AUTH#ws_id and central checks it in sqlite. also a seed script with some stations and operators (use some places from krakow)
Prompt: can 2 threads use the same sqlite connection or will it break
Prompt: sometimes the monitor gets the wrong reply from central, i think the ping thread and the health thread send at the same time on the same socket. how do i fix that
Prompt: if i pull out the network cable central never notices the monitor is gone. how do i fix that
Prompt: give me a docker compose with just kafka for local testing, no zookeeper
Prompt: i dont get the listeners part, why localhost:9092 for me and kafka:19092 for containers
Prompt: help me plan the kafka topics before i code anything. which app writes and reads what? and i dont want old START commands coming back after a restart
Prompt: now central has to answer irrigation requests: RECEIVED, check operator and duration, check the station is AVAILABLE, then START and AUTHORIZED, or DENIED with a reason
Prompt: central just freezes after the first request, no error nothing
Prompt: engine watering now: send telemetry every second and FINISHED at the end with why it ended (time, stop, fault, blocked)
Prompt: whats the difference between event.wait(1) and time.sleep(1)
Prompt: how does the FO know which messages are for him if everyone reads the same topic
Prompt: the first START after i start the engine sometimes just disappears?? the second one works fine
Prompt: the dashboard buttons sometimes dont do anything when i click them
Prompt: explain event delegation
Prompt: make dockerfiles for each module with uv and a compose file that runs everything
Prompt: central crashes in docker because kafka isnt ready yet. depends_on doesnt seem to help?
Prompt: whats the difference between a docker image and a container
Prompt: i was gonna use railway but turns out it doesn’t work so we have to follow the aws tutorial pdf from class, wrrite the deploy.yml
Prompt: ecs doesnt pass arguments, only env variables. how do i make central read them but still work with args locally
Prompt: dashboard works on the ecs link but my monitors cant connect to port 5500. why??
Prompt: if kafka isnt up when central starts, central keeps running but doesnt answer anything. also the terminal gets spammed with kafka errors
Prompt: the correction guide says FO should see its results after a restart. how do i do that
Prompt: im preparing for the exam. explain one full irrigation from start to end, what goes over sockets and what over kafka. then ask me questions like what happens if the monitor dies and correct me
Prompt: go through the whole repo and add polish comments to every function, what it does and how it connects to the rest

-==-

add a short comment before every module, method and at the top of each file explaining exactly what it does and how

i want a tiny local menu on the monitor, just s for status (central connected?, engine address, health). how do i run input() in a thread without freezing the rest?

Ive added regions for our watering stations, show me all the exact places where the code needs to be changed to ensure the program working correctly

for the region thing in the pdf, kafka needs one partition per region. if i just put the region in the message key, does kafka put it on the right partition, or do i have to pick the partition number myself when producing

in modules which dont have it yet, implement a central health check and add messages which correspond to the current state

update uv lock with needed info after adding new packages

ok do the POST /auth. body with ws_id and token, same X-Registry-Key as the rest. hash the token and compare to whats in sqlite, check expiry. 200 + station info / 401 / 404 with a reason string

add r = register, d = unregister, s = status but also show the registry line. if location/region werent passed as args, ask in the r flow. registry errors should just print, not kill the monitor

don't let a revoked station get irrigations or block/activate commands until it authenticates again, and make the reason clear in the reply

central shouldnt keep a hardcoded stations table anymore. stations register in WM_Registry, so on AUTH central has to ask the registry if the token is legit. sketch how that should work before we code it

go through the whole repo and find every place that still assumes the old authentication shape or that should show/store the key. Then make those changes: Central issues/persists the key, puts it in the AUTH OK reply, monitor and engine carry it through IDENTIFY, and anywhere we log or show it use a fingerprint instead of the raw key. Don't invent extra features beyond that.

encrypt the kafka traffic between central and the stations with each station’s key (the one we already issue after auth). find every place that publishes or reads station kafka messages and wire encrypt/decrypt in, including decrypt failures shown somehow. no extra features.

add a tooggle to fake a wrong station key, so we can demo the unintelligible-messages case. find every place that encrypts/decrypts with the real key and route it through that, plus don’t start irrigation while the station has a key error.

make a separate rest api process next to central that only follows the state central already publishes, expose the usual read endpoints plus weather write for wm_w behind an api key. same package, new entrypoint. 

make the dashboard in a way that every station has a different key without showing the key itself

wire weather alerts from wm_w into central: bad weather puts the station out of service for new irrigations (running one finishes), clear alert brings it back, tell the engine and show it on the dashboard. find every place that needs that.

according to the next milestone add the wather office module, make it every few seconds pull stations from the api, check openweather for frost/rain, push the result back, key is already in env

the professor will change a station's city during the evaluation without restarting anything. add a menu option and a file for that, so a change works from the next check

when api central restarts it has no state until the next snapshot. make it start with the latest state right away

if api_central or central go down the front should still show the last known state and a clear message, not an empty page or any other error. how should i handle that?

add a public only front that gets seperated by admin and doesnt have any buttons, make it similar to what already exists, it should proxy to the api and not stop irrigations etc when it goes down

update every single dockerfile and docker compose for the second release

add two lab compose files for when the core is already in the cloud: one machine runs fo + weather, the other runs stations.

as railway is working, well be switching to that. make all the prep for railway and give steps on how to deploy everything

due to the limits of free plan of railway i cannot have the front as a different block, change the docker compose files in a way that ill be turned on locally

go through the r1 and r2 specs and correction guides and compare them with the repo. tell me what's done, what's missing and what could cost me points at the evaluation. don't edit anything

think about which error messages from the correction guide are still missing and add them where they're missing, with as few changes as possible