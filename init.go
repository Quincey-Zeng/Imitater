package bamboo

import (
	"flag"
	"net/http"

	"github.com/gitferry/bamboo/config"
	"github.com/gitferry/bamboo/crypto"
	"github.com/gitferry/bamboo/log"
)

func Init() {
	flag.Parse()
	log.Setup()
	config.Configuration.Load()
	if err := crypto.SetIDHashScheme(config.Configuration.GetHashScheme()); err != nil {
		log.Fatal(err)
	}
	http.DefaultTransport.(*http.Transport).MaxIdleConnsPerHost = 1000
}
