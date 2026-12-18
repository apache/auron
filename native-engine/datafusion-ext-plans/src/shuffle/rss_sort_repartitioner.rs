// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Weak;

use async_trait::async_trait;
use auron_jni_bridge::{
    conf,
    conf::{DoubleConf, LongConf},
};
use auron_memmgr::{MemConsumer, MemConsumerInfo, MemManager};
use datafusion::{common::Result, physical_plan::metrics::Time};
use futures::lock::Mutex;
use jni::objects::GlobalRef;
use once_cell::sync::OnceCell;

use crate::{
    common::lazy::LazyBatchRef,
    shuffle::{Partitioning, ShuffleRepartitioner, buffered_data::BufferedData},
};

pub struct RssSortShuffleRepartitioner {
    mem_consumer_info: OnceCell<Weak<MemConsumerInfo>>,
    data: Mutex<BufferedData>,
    rss: GlobalRef,
}

impl RssSortShuffleRepartitioner {
    pub fn new(
        partition_id: usize,
        rss_partition_writer: GlobalRef,
        partitioning: Partitioning,
        output_io_time: Time,
        sort_time: Time,
        serialize_time: Time,
        compress_time: Time,
    ) -> Self {
        Self {
            mem_consumer_info: OnceCell::new(),
            data: Mutex::new(BufferedData::new(
                partitioning,
                partition_id,
                output_io_time,
                sort_time,
                serialize_time,
                compress_time,
            )),
            rss: rss_partition_writer,
        }
    }
}

#[async_trait]
impl MemConsumer for RssSortShuffleRepartitioner {
    fn name(&self) -> &str {
        "RssSortShuffleRepartitioner"
    }

    fn set_consumer_info(&self, consumer_info: Weak<MemConsumerInfo>) {
        self.mem_consumer_info
            .set(consumer_info)
            .expect("consumer info already set");
    }

    fn get_consumer_info(&self) -> &Weak<MemConsumerInfo> {
        self.mem_consumer_info.get().expect("consumer info not set")
    }

    async fn spill(&self) -> Result<()> {
        let data = self.data.lock().await.drain();
        let rss = self.rss.clone();

        tokio::task::spawn_blocking(move || data.write_rss(rss))
            .await
            .expect("tokio error")?;
        self.update_mem_used(0).await?;
        Ok(())
    }
}

impl Drop for RssSortShuffleRepartitioner {
    fn drop(&mut self) {
        MemManager::deregister_consumer(self);
    }
}

#[async_trait]
impl ShuffleRepartitioner for RssSortShuffleRepartitioner {
    async fn insert_batch(&self, input: LazyBatchRef) -> Result<()> {
        // update memory usage before adding to buffered data
        let mem_used =
            self.data.lock().await.mem_used() + input.get_estimated_materialized_mem_size() * 2;
        self.update_mem_used(mem_used).await?;

        // add batch to buffered data
        let mem_used = {
            let mut data = self.data.lock().await;
            data.add_batch(input)?;
            data.mem_used()
        };
        self.update_mem_used(mem_used).await?;

        // we are likely to spill more frequently because the cost of spilling a shuffle
        // repartition is lower than other consumers.
        // rss shuffle spill has even lower cost than normal shuffle
        static PCT_THRESHOLD: OnceCell<f64> = OnceCell::new();
        static SIZE_THRESHOLD: OnceCell<i64> = OnceCell::new();
        let pct_threshold =
            *PCT_THRESHOLD.get_or_init(|| conf::RSS_SPILL_MEMORY_FRACTION.value().unwrap_or(0.4));
        let size_threshold =
            *SIZE_THRESHOLD.get_or_init(|| conf::RSS_SPILL_MEMORY_SIZE.value().unwrap_or(0));
        if self.mem_used_percent() > pct_threshold
            || (size_threshold > 0 && self.mem_used() > size_threshold as usize)
        {
            self.spill().await?;
        }
        Ok(())
    }

    async fn shuffle_write(&self) -> Result<()> {
        self.spill().await?;
        Ok(())
    }
}
