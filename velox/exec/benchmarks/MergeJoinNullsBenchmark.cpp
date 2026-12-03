/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Measures filtered left joins without copying away the output encoding.
#include <folly/init/Init.h>
#include <chrono>
#include <iostream>
#include "velox/exec/Cursor.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TaskMonitor.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/parse/TypeResolver.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;
using namespace facebook::velox::exec;
using namespace facebook::velox::exec::test;

namespace {
class JoinBenchmark : public facebook::velox::test::VectorTestBase {
 public:
  JoinBenchmark(
      vector_size_t batchSize,
      int rejectPercent,
      int stringLength,
      bool constant) {
    constexpr vector_size_t kTotalRows = 65536;
    for (vector_size_t offset = 0; offset < kTotalRows; offset += batchSize) {
      const auto size = std::min(batchSize, kTotalRows - offset);
      auto keys = makeFlatVector<int64_t>(
          size, [offset](auto row) { return offset + row; });
      auto scores = makeFlatVector<int64_t>(size, [=](auto row) {
        return (offset + row) % 100 < rejectPercent ? 10 : 1;
      });
      left_.push_back(makeRowVector({"lk", "score"}, {keys, scores}));
      VectorPtr payload;
      if (stringLength == 0) {
        payload = constant
            ? VectorPtr(makeConstant<int64_t>(42, size))
            : VectorPtr(makeFlatVector<int64_t>(size, [](auto) { return 42; }));
      } else {
        const std::string text(stringLength, 'x');
        payload = constant
            ? VectorPtr(makeConstant(StringView(text), size))
            : VectorPtr(makeFlatVector<StringView>(size, [&](auto) {
                return StringView(text);
              }));
      }
      right_.push_back(makeRowVector({"rk", "payload"}, {keys, payload}));
    }
    PlanBuilder builder;
    plan_ = builder.values(left_)
                .mergeJoin(
                    {"lk"},
                    {"rk"},
                    builder.newPlan().values(right_).planNode(),
                    "score < 5",
                    {"lk", "payload"},
                    core::JoinType::kLeft)
                .planNode();
    batchSize_ = batchSize;
    expectedChecksum_ = stringLength == 0 ? 42 : stringLength;
    expectedNulls_ = 0;
    for (int row = 0; row < kTotalRows; ++row) {
      expectedNulls_ += row % 100 < rejectPercent;
    }
  }

  void run() {
    CursorParameters parameters;
    parameters.planNode = plan_;
    parameters.copyResult = false;
    parameters.maxDrivers = 1;
    parameters.queryCtx = core::QueryCtx::create(executor_.get());
    parameters.queryConfigs = {
        {core::QueryConfig::kPreferredOutputBatchRows,
         std::to_string(batchSize_)},
        {core::QueryConfig::kPreferredOutputBatchBytes, "67108864"}};
    auto cursor = TaskCursor::create(parameters);
    uint64_t rows = 0;
    uint64_t nulls = 0;
    uint64_t checksum = 0;
    while (cursor->moveNext()) {
      const auto& output = cursor->current();
      const auto& payload = output->childAt(1);
      SelectivityVector selected(output->size());
      DecodedVector decoded(*payload, selected);
      for (vector_size_t row = 0; row < output->size(); ++row) {
        if (decoded.isNullAt(row)) {
          ++nulls;
        } else if (payload->typeKind() == TypeKind::VARCHAR) {
          checksum += decoded.valueAt<StringView>(row).size();
        } else {
          checksum += decoded.valueAt<int64_t>(row);
        }
      }
      outputBytes_ = std::max(outputBytes_, payload->retainedSize());
      rows += output->size();
    }
    TaskMonitor::waitForCompletion(*cursor->task());
    VELOX_CHECK_EQ(rows, 65536);
    VELOX_CHECK_EQ(nulls, expectedNulls_);
    VELOX_CHECK_EQ(checksum, (65536 - expectedNulls_) * expectedChecksum_);
  }
  uint64_t outputBytes() const {
    return outputBytes_;
  }

 private:
  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_{
      std::make_shared<folly::CPUThreadPoolExecutor>(2)};
  std::vector<RowVectorPtr> left_;
  std::vector<RowVectorPtr> right_;
  core::PlanNodePtr plan_;
  vector_size_t batchSize_;
  uint64_t expectedNulls_;
  uint64_t outputBytes_{0};
  uint64_t expectedChecksum_;
};
} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  memory::MemoryManager::initialize({});
  functions::prestosql::registerAllScalarFunctions();
  parse::registerTypeResolver();
  std::cout
      << "batch_rows,reject_pct,string_bytes,constant,repeat,ms,retained_output_bytes\n";
  for (auto batchSize : {1024, 16384}) {
    for (auto rejectPercent : {0, 1, 50, 100}) {
      for (auto stringLength : {0, 8, 256}) {
        for (bool constant : {false, true}) {
          JoinBenchmark benchmark(
              batchSize, rejectPercent, stringLength, constant);
          benchmark.run(); // Warm up before collecting samples.
          for (int repeat = 0; repeat < 7; ++repeat) {
            const auto start = std::chrono::steady_clock::now();
            benchmark.run();
            const auto ms = std::chrono::duration<double, std::milli>(
                                std::chrono::steady_clock::now() - start)
                                .count();
            std::cout << batchSize << ',' << rejectPercent << ','
                      << stringLength << ',' << constant << ',' << repeat << ','
                      << ms << ',' << benchmark.outputBytes() << '\n';
          }
        }
      }
    }
  }
}
