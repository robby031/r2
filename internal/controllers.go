package internal

import (
	"net/http"
	"r2/storage"

	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/gin-gonic/gin"
)

func init() {
	files := router.Group("v1")
	files.POST("upload", uploadFile)
	files.POST("verify", verifyChecksum)
	files.GET("url", getFileURL)
	files.GET("list", listFiles)
	files.GET("usage", getStorageUsage)
	files.DELETE("", deleteFile)
}

type uploadRequest struct {
	Folder       string `form:"folder"`
	CacheControl string `form:"cache_control"`
}

type verifyRequest struct {
	Key            string `json:"key" binding:"required"`
	ChecksumSHA256 string `json:"checksum_sha256" binding:"required"`
}

type listFilesResponse struct {
	Bucket string             `json:"bucket"`
	Folder string             `json:"folder,omitempty"`
	Total  int                `json:"total"`
	Files  []storage.FileItem `json:"files"`
}

func uploadFile(ctx *gin.Context) {
	fileHeader, err := ctx.FormFile("file")
	if err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "File tidak valid atau kosong"})
		return
	}

	var reqBody uploadRequest
	if err := ctx.ShouldBind(&reqBody); err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	file, err := fileHeader.Open()
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "Gagal membuka file"})
		return
	}
	defer file.Close()

	folder := strings.Trim(strings.TrimSpace(reqBody.Folder), "/")
	key := fileHeader.Filename
	if folder != "" {
		key = folder + "/" + fileHeader.Filename
	}

	cacheControl := strings.TrimSpace(reqBody.CacheControl)
	if cacheControl == "" {
		cacheControl = "public, max-age=31536000"
	}

	contentType := fileHeader.Header.Get("Content-Type")

	res, err := r2Client.Upload(ctx.Request.Context(), key, file, []storage.UploadOptions{
		{
			ContentType:       contentType,
			CacheControl:      cacheControl,
			ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
			FileSize:          fileHeader.Size,
		},
	})
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	ctx.JSON(http.StatusOK, res)
}

func deleteFile(ctx *gin.Context) {
	key := ctx.Query("key")
	if key == "" {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "Parameter 'key' wajib diisi"})
		return
	}

	if err := r2Client.Delete(ctx.Request.Context(), key); err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	ctx.JSON(http.StatusOK, gin.H{"message": "File berhasil dihapus"})
}

func getFileURL(ctx *gin.Context) {
	key := ctx.Query("key")
	if key == "" {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "Parameter 'key' wajib diisi"})
		return
	}

	minutes := 60
	if expParam := ctx.Query("expires"); expParam != "" {
		if parsed, err := strconv.Atoi(expParam); err == nil && parsed > 0 {
			minutes = parsed
		}
	}

	res, err := r2Client.Get(ctx.Request.Context(), key, time.Duration(minutes)*time.Minute)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	ctx.JSON(http.StatusOK, res)
}

func listFiles(ctx *gin.Context) {
	bucket := ctx.Query("bucket")
	folder := strings.Trim(strings.TrimSpace(ctx.Query("folder")), "/")

	prefix := ""
	if folder != "" {
		prefix = folder + "/"
	}

	files, err := r2Client.List(ctx.Request.Context(), bucket, prefix, 60*time.Minute)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	ctx.JSON(http.StatusOK, listFilesResponse{
		Bucket: bucket,
		Folder: folder,
		Total:  len(files),
		Files:  files,
	})
}

func verifyChecksum(ctx *gin.Context) {
	var reqBody verifyRequest
	if err := ctx.ShouldBindJSON(&reqBody); err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "Field 'key' dan 'checksum_sha256' wajib diisi"})
		return
	}

	res, err := r2Client.VerifyChecksum(ctx.Request.Context(), reqBody.Key, reqBody.ChecksumSHA256)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if !res.Valid {
		ctx.JSON(http.StatusUnprocessableEntity, gin.H{
			"message": "Checksum tidak cocok!",
			"result":  res,
		})
		return
	}

	ctx.JSON(http.StatusOK, res)
}

func getStorageUsage(ctx *gin.Context) {
	res, err := r2Client.GetUsage(ctx.Request.Context(), true)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	ctx.JSON(http.StatusOK, res)
}
