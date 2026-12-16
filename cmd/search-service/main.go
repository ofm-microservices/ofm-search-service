package main

import (
	appfx "search-service/internal/fx"

	"go.uber.org/fx"
)

func newApp() *fx.App {
	return fx.New(
		appfx.ConfigModule,
		appfx.LoggerModule,
		appfx.TracingModule,
		appfx.AppModule,
		appfx.StorageModule,
		appfx.MessagingModule,
		appfx.FileModule,
		appfx.ServiceModule,
		appfx.PresentationModule,
	)
}

var runApp = (*fx.App).Run

func main() {
	runApp(newApp())
}
