module github.com/ashtonian/mqttv5/transport/ws

go 1.27.2

require (
	github.com/ashtonian/mqttv5 v0.16.1
	github.com/gobwas/ws v1.6.1
)

require github.com/gobwas/httphead v0.1.0 // indirect

replace github.com/ashtonian/mqttv5 => ../..
