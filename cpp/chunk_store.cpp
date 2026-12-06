#include "chunk_store.hpp"

#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <bcrypt.h>

#include <algorithm>
#include <atomic>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <utility>

namespace p2p::chunk_store {
namespace {

namespace fs = std::filesystem;
using protocol::Bytes;
using protocol::Digest;
constexpr std::size_t block_size = 65536;

void append_hex(std::string& out, std::uint32_t value, unsigned digits) {
    constexpr char hex[] = "0123456789abcdef";
    while (digits != 0) {
        --digits;
        out.push_back(hex[(value >> (4 * digits)) & 0xf]);
    }
}

// Each writer gets a private directory on the destination filesystem.
struct StagedFile {
    fs::path directory;
    fs::path path;

    explicit StagedFile(const fs::path& destination) {
        auto parent = destination.parent_path();
        if (parent.empty()) {
            parent = ".";
        }
        fs::create_directories(parent);
        static std::atomic<std::uint64_t> next{0};
        for (;;) {
            const auto name = ".p2p-stage-" + std::to_string(GetCurrentProcessId()) +
                              "-" + std::to_string(next++);
            auto candidate = parent / name;
            auto temporary_path = candidate / "data";
            if (fs::create_directory(candidate)) {
                directory = std::move(candidate);
                path = std::move(temporary_path);
                break;
            }
        }
    }

    StagedFile(const StagedFile&) = delete;
    StagedFile& operator=(const StagedFile&) = delete;

    ~StagedFile() {
        std::error_code ignored;
        fs::remove(path, ignored);
        fs::remove(directory, ignored);
    }

    void publish(const fs::path& destination) const {
        if (!MoveFileExW(path.c_str(), destination.c_str(), MOVEFILE_REPLACE_EXISTING)) {
            const auto error = std::error_code(static_cast<int>(GetLastError()), std::system_category());
            throw fs::filesystem_error("Could not publish file", path, destination, error);
        }
    }
};

// BCrypt supplies SHA-256 through the Windows system library.
struct Sha256 {
    BCRYPT_ALG_HANDLE algorithm = nullptr;
    BCRYPT_HASH_HANDLE hash = nullptr;

    Sha256() {
        if (BCryptOpenAlgorithmProvider(&algorithm, BCRYPT_SHA256_ALGORITHM, nullptr, 0) < 0) {
            throw std::runtime_error("Could not open SHA-256 provider");
        }
        if (BCryptCreateHash(algorithm, &hash, nullptr, 0, nullptr, 0, 0) < 0) {
            BCryptCloseAlgorithmProvider(algorithm, 0);
            throw std::runtime_error("Could not create SHA-256 hash");
        }
    }

    Sha256(const Sha256&) = delete;
    Sha256& operator=(const Sha256&) = delete;

    ~Sha256() {
        BCryptDestroyHash(hash);
        BCryptCloseAlgorithmProvider(algorithm, 0);
    }

    void update(const std::uint8_t* data, std::size_t length) {
        // BCrypt takes a mutable pointer but does not modify its input buffer.
        if (BCryptHashData(hash, const_cast<std::uint8_t*>(data), static_cast<ULONG>(length), 0) < 0) {
            throw std::runtime_error("Could not update SHA-256 hash");
        }
    }

    Digest finish() {
        Digest digest{};
        if (BCryptFinishHash(hash, digest.data(), static_cast<ULONG>(digest.size()), 0) < 0) {
            throw std::runtime_error("Could not finalize SHA-256 hash");
        }
        return digest;
    }
};

std::ifstream open_input(const fs::path& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        throw std::runtime_error("Could not open input file");
    }
    return input;
}

std::ofstream open_output(const fs::path& path) {
    std::ofstream output(path, std::ios::binary);
    output.exceptions(std::ios::badbit | std::ios::failbit);
    return output;
}

using Block = std::array<std::uint8_t, block_size>;

std::size_t read_block(std::istream& input, Block& block, std::size_t limit) {
    input.read(reinterpret_cast<char*>(block.data()), static_cast<std::streamsize>(limit));
    if (input.bad() || (input.fail() && !input.eof())) {
        throw std::runtime_error("Could not read input file");
    }
    return static_cast<std::size_t>(input.gcount());
}

Bytes read_bytes(std::istream& input, std::size_t limit) {
    Bytes data;
    Block block;
    while (data.size() < limit && !input.eof()) {
        const auto length = read_block(input, block, std::min(block.size(), limit - data.size()));
        data.insert(data.end(), block.begin(), block.begin() + length);
    }
    return data;
}

void write_bytes(std::ostream& output, const std::uint8_t* data, std::size_t length) {
    while (length != 0) {
        const auto size = std::min(length, block_size);
        output.write(reinterpret_cast<const char*>(data), static_cast<std::streamsize>(size));
        data += size;
        length -= size;
    }
}

void read_and_hash(std::istream& input, Sha256& hash, std::ostream* output = nullptr) {
    Block block;
    while (!input.eof()) {
        const auto size = read_block(input, block, block.size());
        if (size != 0) {
            hash.update(block.data(), size);
            if (output != nullptr) {
                write_bytes(*output, block.data(), size);
            }
        }
    }
}

} // namespace

Digest get_file_id(const fs::path& path) {
    auto input = open_input(path);
    Sha256 hash;
    read_and_hash(input, hash);
    return hash.finish();
}

Digest hash_bytes(const Bytes& bytes) {
    Sha256 hash;
    for (std::size_t offset = 0; offset < bytes.size();) {
        const auto size = std::min(block_size, bytes.size() - offset);
        hash.update(bytes.data() + offset, size);
        offset += size;
    }
    return hash.finish();
}

fs::path get_chunk_path(const fs::path& storage_dir, const Digest& file_id, std::uint32_t chunk_index) {
    std::string directory;
    directory.reserve(64);
    for (const auto byte : file_id) {
        append_hex(directory, byte, 2);
    }
    std::string filename;
    append_hex(filename, chunk_index, 8);
    return storage_dir / directory / (filename + ".chunk");
}

fs::path store_chunk(const fs::path& storage_dir, const Digest& file_id, std::uint32_t chunk_index,
                     const Bytes& chunk_data) {
    const auto destination = get_chunk_path(storage_dir, file_id, chunk_index);
    const StagedFile staged(destination);
    auto output = open_output(staged.path);
    write_bytes(output, chunk_data.data(), chunk_data.size());
    output.close();
    staged.publish(destination);
    return destination;
}

Bytes load_chunk(const fs::path& storage_dir, const Digest& file_id, std::uint32_t chunk_index) {
    auto input = open_input(get_chunk_path(storage_dir, file_id, chunk_index));
    return read_bytes(input, std::numeric_limits<std::size_t>::max());
}

bool has_chunk(const fs::path& storage_dir, const Digest& file_id, std::uint32_t chunk_index) {
    std::error_code ignored;
    return fs::is_regular_file(get_chunk_path(storage_dir, file_id, chunk_index), ignored);
}

bool delete_chunk(const fs::path& storage_dir, const Digest& file_id, std::uint32_t chunk_index) {
    return has_chunk(storage_dir, file_id, chunk_index) &&
           fs::remove(get_chunk_path(storage_dir, file_id, chunk_index));
}

std::vector<std::uint32_t> split_and_store_file(const fs::path& source_path, const fs::path& storage_dir,
                                               const Digest& file_id, std::uint32_t chunk_size) {
    if (chunk_size == 0) {
        throw std::invalid_argument("Chunk size must be positive");
    }
    auto source = open_input(source_path);
    std::vector<std::uint32_t> indices;
    for (;;) {
        const auto data = read_bytes(source, chunk_size);
        if (data.empty()) {
            return indices;
        }
        if (indices.size() > std::numeric_limits<std::uint32_t>::max()) {
            throw std::overflow_error("Chunk index exceeds uint32");
        }
        const auto index = static_cast<std::uint32_t>(indices.size());
        store_chunk(storage_dir, file_id, index, data);
        indices.push_back(index);
    }
}

fs::path assemble_file(const fs::path& storage_dir, const Digest& file_id, std::uint64_t chunk_count,
                       const fs::path& destination_path) {
    if (chunk_count > std::uint64_t{1} + std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("Chunk count exceeds the addressable index range");
    }
    const StagedFile staged(destination_path);
    auto output = open_output(staged.path);
    Sha256 hash;
    for (std::uint64_t index = 0; index < chunk_count; ++index) {
        auto input = open_input(get_chunk_path(storage_dir, file_id, static_cast<std::uint32_t>(index)));
        read_and_hash(input, hash, &output);
    }
    output.close();
    if (hash.finish() != file_id) {
        throw std::invalid_argument("Reassembled file SHA-256 does not match file_id");
    }
    staged.publish(destination_path);
    return destination_path;
}

} // namespace p2p::chunk_store
