package appfx

import "go.uber.org/fx"

// Module is the compatibility bundle of all FX modules used by search-service.
var Module = fx.Options(
	ConfigModule,
	LoggerModule,
	TracingModule,
	AppModule,
	StorageModule,
	MessagingModule,
	FileModule,
	ServiceModule,
	PresentationModule,
)
