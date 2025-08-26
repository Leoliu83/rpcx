//go:build linux
// +build linux

package client

import (
	"context"
	"io"
	"log"
	"net"
	"os"
	"syscall"
	"unsafe"

	"github.com/juju/ratelimit"
	"github.com/smallnest/rpcx/share"
)

// SendFile sends a local file to the server.
// fileName is the path of local file.
// rateInBytesPerSecond can limit bandwidth of sending,  0 means does not limit the bandwidth, unit is bytes / second.
func (c *xClient) SendFileDirectIO(ctx context.Context, fileName string, rateInBytesPerSecond int64, meta map[string]string) error {
	return c.SendFileByOffsetDirectIO(ctx, fileName, rateInBytesPerSecond, meta, 0)
}

// SendFile sends a local file to the server.
// fileName is the path of local file.
// rateInBytesPerSecond can limit bandwidth of sending,  0 means does not limit the bandwidth, unit is bytes / second.
func (c *xClient) SendFileByOffsetDirectIO(ctx context.Context, fileName string, rateInBytesPerSecond int64, meta map[string]string, breakPoint int64) error {
	flags := os.O_RDONLY | syscall.O_DIRECT
	file, err := os.OpenFile(fileName, flags, os.ModePerm)
	if err != nil {
		return err
	}

	defer file.Close()

	fi, err := os.Stat(fileName)
	if err != nil {
		return err
	}

	args := share.FileTransferArgs{
		FileName: fi.Name(),
		FileSize: fi.Size(),
		Meta:     meta,
	}

	ctx = setServerTimeout(ctx)

	reply := &share.FileTransferReply{}
	err = c.Call(ctx, "TransferFile", args, reply)
	if err != nil {
		return err
	}

	conn, err := net.DialTimeout("tcp", reply.Addr, c.option.ConnectTimeout)
	if err != nil {
		return err
	}

	defer conn.Close()

	_, err = conn.Write(reply.Token)
	if err != nil {
		return err
	}

	var tb *ratelimit.Bucket

	if rateInBytesPerSecond > 0 {
		tb = ratelimit.NewBucketWithRate(float64(rateInBytesPerSecond), rateInBytesPerSecond)
	}

	if breakPoint > 0 {
		file.Seek(breakPoint, io.SeekStart)
	}
	// 获取对齐后的 buffer
	transferBufferSize := GetRecommendedChunkSize(fi.Size())
	log.Printf("recommand chunk size is [%d] \n", transferBufferSize)
	sendBuffer := AllocateAlignedBuffer(transferBufferSize)
	log.Printf("recommand buffer size is [%d] \n", len(sendBuffer))

loop:
	for {
		select {
		case <-ctx.Done():
		default:
			if tb != nil {
				tb.Wait(int64(transferBufferSize))
			}
			n, err := file.Read(sendBuffer)
			if err != nil {
				if err == io.EOF {
					return nil
				} else {
					return err
				}
			}
			if n == 0 {
				break loop
			}
			_, err = conn.Write(sendBuffer[:n])
			if err != nil {
				if err == io.EOF {
					return nil
				} else {
					return err
				}
			}
		}
	}

	return nil
}

// AllocateAlignedBuffer 分配对齐的缓冲区
func AllocateAlignedBuffer(size int) []byte {
	// 1. 假设 size = 1000
	alignment := 4096
	// 确保大小是对齐的
	// 这个公式的作用是向上取整到最近的对齐边界
	// 2. 对齐数据大小为扇区大小的倍数 4096
	alignedSize := getSmartAlignment(size)
	if size%alignment != 0 {
		alignedSize = ((size + alignment - 1) / alignment) * alignment
	}
	// 分配对齐的内存
	// 3. 分配大于 alignedSize 内存用于寻找对齐内存，即 4096+4096
	buf := make([]byte, alignedSize+alignment+1)
	buf = buf[1:]

	// 计算对齐的起始地址
	// 4. 找到内存数组的其实内存地址
	addr := uintptr(unsafe.Pointer(&buf[0])) // 原始地址
	// 解释：
	// alignment - 1 = 4095 = 0x0FFF (二进制: 111111111111)
	// ^(alignment - 1) = 0xF000 (二进制: 111100000000000)
	// &^ 操作清除低12位，实现4096字节对齐
	// 因为 4,096 的二进制形式是 1,0000,0000,0000，后 12 位全 0
	// 直接清除后 12 位，就可以实现 "向下取" 4096 的倍数，即 4097 清除 后 12 位后，就变为 4096
	alignedAddr := (addr + uintptr(alignment) - 1) &^ (uintptr(alignment) - 1) // 对齐地址
	offset := alignedAddr - addr                                               // 偏移量
	buf = buf[offset : offset+uintptr(alignedSize)]

	return buf
}

// 根据数据大小智能选择对齐大小
func getSmartAlignment(dataSize int) int {
	switch {
	case dataSize <= 4*1024: // ≤4KB
		return 4096
	case dataSize <= 64*1024: // ≤64KB
		return 64 * 1024
	case dataSize <= 1024*1024: // ≤1MB
		return 1024 * 1024
	case dataSize <= 16*1024*1024: // ≤16MB
		return 4 * 1024 * 1024
	default: // >16MB
		return 4 * 1024 * 1024 // 不超过4MB
	}
}
