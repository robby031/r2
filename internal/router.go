package internal

import (
	"r2/storage"

	"github.com/gin-gonic/gin"
)

var (
	router   = createRouter()
	r2Client *storage.Client
)

func createRouter() *gin.Engine {
	result := gin.Default()
	result.ContextWithFallback = true
	return result
}

func Router(storage *storage.Client) *gin.Engine {
	r2Client = storage
	return router
}
