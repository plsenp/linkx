package main

// 对象存储的最小客户端。只给 GC 的断言用:那些断言必须看「对象真的没了」,
// 而如果走被测代码自己的封装,就等于让被测者自证。
//
// 参数与 e2e/archiver*.json 里的 object_store 一致。改那边要同步这里 ——
// 这是刻意的重复:e2e 不该 import 服务端配置结构,那会把「配置长什么样」
// 变成测试的一部分。

import (
	"bytes"
	"context"
	"fmt"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

const (
	coldEndpoint = "127.0.0.1:58333"
	coldBucket   = "linkx-cold"
	coldPrefix   = "v1"
)

type blobClient struct {
	cli *minio.Client
}

func newBlobClient(ctx context.Context) (*blobClient, error) {
	cli, err := minio.New(coldEndpoint, &minio.Options{
		Creds:  credentials.NewStaticV4("linkx", "linkx-secret", ""),
		Secure: false,
	})
	if err != nil {
		return nil, err
	}
	ok, err := cli.BucketExists(ctx, coldBucket)
	if err != nil {
		return nil, fmt.Errorf("检查 bucket: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("bucket %s 不存在", coldBucket)
	}
	return &blobClient{cli: cli}, nil
}

func (b *blobClient) key(k string) string {
	if coldPrefix == "" {
		return k
	}
	return coldPrefix + "/" + k
}

// put 写一个小对象。内容不重要,存在与否才是断言的对象。
func (b *blobClient) put(ctx context.Context, key string, size int) error {
	body := bytes.Repeat([]byte("x"), size)
	_, err := b.cli.PutObject(ctx, coldBucket, b.key(key), bytes.NewReader(body), int64(size),
		minio.PutObjectOptions{ContentType: "application/octet-stream"})
	return err
}

// exists 判断对象还在。NoSuchKey 是「不存在」,其它错误照常抛出 ——
// 把「存储挂了」当成「对象没了」会让 GC 的断言在故障时假绿。
func (b *blobClient) exists(ctx context.Context, key string) (bool, error) {
	_, err := b.cli.StatObject(ctx, coldBucket, b.key(key), minio.StatObjectOptions{})
	if err == nil {
		return true, nil
	}
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return false, nil
	}
	return false, err
}
