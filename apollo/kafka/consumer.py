"""
    kafka consumer model
    v1.0 - completed ApolloKafkaConsumer with batch polling, manual commit, and lifecycle management
    v1.1 - added graceful unclosed client disposal on failed startup and defensive None check in get_batch()
    v1.2 - updated default subscribed topics to include 'myr-transactions'
    v1.3 - added variable type hints across consumer methods
    v1.4 - added rewind_batch() to reset in-memory fetch positions on database persistence failures
    v1.4.1 - pylance adherence modifications: added local consumer variable type narrowing and cleanup handling in start()
    v1.4.2 - moved KAFKA_HOST/KAFKA_PORT env-var loading into __init__ for runtime evaluation (default bootstrap_servers=None), simplified post-assert bootstrap_servers assignment, added fail-fast validation/logging in __init__ and initialize(), and populated kafka_host/kafka_port attributes
"""

import os
import logging
import asyncio
from asyncio import CancelledError
from typing import Any
from dotenv import load_dotenv
from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord, TopicPartition # TopicPartition for type hinting purpose, caught by uv check (goat fr)

logger: logging.Logger = logging.getLogger(__name__)
load_dotenv()

# ----------------------------------------------------------------------------------------------------------------------------------------------------------

"""
    the apollo kafka consumer handler class
    attributes:
        bootstrap_servers (str | None): target network address for kafka bootstrap servers
        _consumer (AIOKafkaConsumer | None): async kafka consumer client instance from aiokafka
        _topics (tuple[str, ...]): tuple of kafka topics subscribed by the consumer
        _group_id (str): consumer group identifier for offset tracking and partition coordination
        kafka_host (str | None): host name or IP address for kafka bootstrap servers
        kafka_port (str | None): port number for kafka bootstrap servers
    methods:
        __init__ -> initializes the consumer handler with bootstrap servers, subscribed topics, and group id
        initialize -> instantiates the AIOKafkaConsumer instance
        start -> asynchronously starts the kafka consumer connection
        stop -> asynchronously stops the kafka consumer connection
        __aenter__ -> enters the async context manager and starts the consumer
        __aexit__ -> exits the async context manager and stops the consumer
        rewind_batch -> rewinds in-memory fetch positions to earliest uncommitted offsets per partition for retry
        get_batch -> pulls a batch of messages from subscribed topics up to max_records or until timeout_ms
        commit -> manually commits offsets for processed messages adhering to at-least-once delivery
"""
class ApolloKafkaConsumer:
    bootstrap_servers: str | None # target network address for consumer to read
    _consumer: AIOKafkaConsumer | None # the consumer instance
    _topics: tuple[str, ...] # topic(s) to be read by the consumer, tuple for immutability
    _group_id: str # which consumer group id is 
    kafka_host: str | None # host name or IP address for kafka bootstrap servers
    kafka_port: str | None # port number for kafka bootstrap servers

    """
        initializes apollo kafka consumer handler class
        arguments: self, bootstrap_servers (str | None): network address for kafka broker (default: None, resolved at runtime from KAFKA_HOST and KAFKA_PORT env vars), topics (tuple[str, ...]): tuple of topic names to subscribe to (default: ("app-reviews-events", "market-news-events", "myr-transactions")), group_id (str): consumer group identifier (default: "apollo-db-persister")
        EXPECTED TO return: None
    """
    def __init__(self, bootstrap_servers: str | None=None, topics: tuple[str, ...]=("app-reviews-events", "market-news-events", "myr-transactions"), group_id: str="apollo-db-persister") -> None:
        try:
            if bootstrap_servers is not None:
                self.bootstrap_servers = bootstrap_servers
            else:
                self.kafka_host: str | None = os.getenv("KAFKA_HOST")
                self.kafka_port: str | None = os.getenv("KAFKA_PORT")
                assert self.kafka_host is not None and self.kafka_port is not None # check service.py for explanation of assert
                self.bootstrap_servers = f"{self.kafka_host}:{self.kafka_port}"
            self.kafka_host = None if self.bootstrap_servers is None else self.bootstrap_servers.split(":")[0] # ensure kafka_host and kafka_port are also populated when custom bootstrap_servers is passed
            self.kafka_port = None if self.bootstrap_servers is None else self.bootstrap_servers.split(":")[1]
            self._topics: tuple[str, ...] = topics # change default list of subscribed topics in the parameters dont forget ts again
            self._group_id: str = group_id
            self._consumer: AIOKafkaConsumer | None = None
        except AssertionError:
            logger.error("(Apollo) Kafka Consumer initialization failed: bootstrap_servers is None and KAFKA_HOST or KAFKA_PORT environment variables are not set")
            raise
        except Exception as e:
            logger.error(f"(Apollo) Error while initializing Kafka Consumer: {e}")
            raise
    
    """
        initializes kafka consumer instance of the handler class
        arguments: self
        EXPECTED TO return: None
    """
    def initialize(self) -> None:
        try:
            if self._consumer is None:
                assert self.bootstrap_servers is not None
                self._consumer = AIOKafkaConsumer(
                    *self._topics, # unpacking the topics list
                    bootstrap_servers=self.bootstrap_servers,
                    group_id=self._group_id,
                    enable_auto_commit=False, # we control the offset manually (await consumer.commit() later after successful db push, adhering at-least once delivery)
                    auto_offset_reset="earliest" # start reading from the beginning of the topic if no offset is found
                )
                logger.info(f"(Apollo) Kafka Consumer initialized successfully with bootstrap servers: {self.bootstrap_servers}")
        except AssertionError:
            logger.error(f"(Apollo) Kafka Consumer initialization failed: bootstrap_servers is None")
            raise
        except Exception as e:
            logger.error(f"(Apollo) Error while initializing Kafka Consumer: {e}")
            if self._consumer is not None:
                self._consumer = None # if error, set consumer back to None to allow retries
            raise
        
    """
        starts kafka consumer instance and joins the consumer group
        arguments: self
        EXPECTED TO return: None
    """
    async def start(self) -> None:
        try:
            consumer: AIOKafkaConsumer | None = self._consumer
            if consumer is None:
                try:
                    self.initialize()
                    consumer = self._consumer
                    assert consumer is not None # check service.py for explanation of assert
                    await consumer.start()
                    self._consumer = consumer
                    logger.info(f"(Apollo) Kafka Consumer started successfully with bootstrap servers: {self.bootstrap_servers}")
                except Exception as e:
                    logger.error(f"(Apollo) Error while starting Kafka Consumer: {e}")
                    if consumer is not None:
                        consumer = None
                    if self._consumer is not None: # in case of KafkaConnectionError where AIOKafkaConsumer instance is made but no connection succeed, it will also be stopped gracefully this time """
                        """
                            2026-09-13 18:44:05,372 [ERROR] Unclosed AIOKafkaConsumer consumer: <aiokafka.consumer.consumer.AIOKafkaConsumer object at 0x74c71e557bf0>
                        """
                        await self._consumer.stop()
                        self._consumer = None
            else:
                logger.info(f"(Apollo) Kafka Consumer already running!")
        except CancelledError:
            logger.info(f"(Apollo) Attempted to start Kafka Consumer, but then was cancelled by the user (KeyboardInterrupt)")
            raise
        except Exception as e:
            logger.error(f"(Apollo) Error while starting Kafka Consumer: {e}")
            if self._consumer is not None:
                await self._consumer.stop()
                self._consumer = None

    """
        stops kafka consumer instance and gracefully leaves the consumer group
        arguments: self
        EXPECTED TO return: None
    """
    async def stop(self) -> None:
        if self._consumer is None:
            logger.info(f"(Apollo) cannot stop Kafka Consumer as it is not running")
        else:
            try:
                await self._consumer.stop()
                self._consumer = None
                logger.info("(Apollo) Kafka Consumer stopped successfully")
            except Exception as e:
                logger.error(f"(Apollo) Error while stopping Kafka Consumer: {e}")
    
    """
        enters the asynchronous context, initializes and starts the kafka consumer instance
        arguments: self
        EXPECTED TO return: the context manager instance (self)
    """
    async def __aenter__(self) -> "ApolloKafkaConsumer":
        await self.start()
        return self
    
    """
        exits the asynchronous context and gracefully stops the kafka consumer connection
        arguments: self, exc_type (exception type, None if no exception), exc_val (exception value, None if no exception), exc_tb (traceback object, None if no exception)
        EXPECTED TO return: None
    """
    async def __aexit__(self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: Any) -> None:
        await self.stop()

    """
        rewinds kafka consumer in-memory fetch positions to earliest uncommitted offsets per topic-partition for a failed batch
        arguments: self, records (list[ConsumerRecord]): list of consumer records from the failed batch
        EXPECTED TO return: None
    """
    def rewind_batch(self, records: list[ConsumerRecord]) -> None: # essentially needed because aiokafka advances its internal fetch position in memory upon polling; if db persisting fails, we must seek() back to the earliest uncommitted offsets so subsequent get_batch() calls retry the failed records
        if self._consumer is None or not records: # early return guard if consumer is dead or records list is empty
            return

        earliest_offsets: dict[TopicPartition, int] = {} # store earliest offsets per topic-partition pair (offsets are monotonically increasing within each partition)
        for record in records:
            tp: TopicPartition = TopicPartition(record.topic, record.partition)
            if tp not in earliest_offsets or record.offset < earliest_offsets[tp]: # offsets are sequential, so the lowest offset encountered in the batch is the earliest uncommitted record
                earliest_offsets[tp] = record.offset

        for tp, offset in earliest_offsets.items(): # iterate through the earliest offsets per topic-partition pair after finding the minimum for each
            self._consumer.seek(tp, offset) # and seek...
        logger.info(f"(Apollo) Successfully rewinded Kafka offsets for {len(earliest_offsets)} partition(s)")

    """
        asynchronously fetches a batch of messages from subscribed topics up to max_records or until timeout_ms expires
        arguments: self, max_records (int): maximum records to pull (default: 100), timeout_ms (int): maximum wait time in milliseconds (default: 1000)
        EXPECTED TO return: list of ConsumerRecord (flattened list of pulled Kafka messages)
    """
    async def get_batch(self, max_records: int=100, timeout_ms: int=1000) -> list[ConsumerRecord]: # timeout is 1 second with max records of 100, our scrapers scrapes little-by-little (around 16 events per run approx), so ts may cause slight delay for smaller scrapes like ts but not a problem when we increase the size (if my marketaux api token is enough that is)
        try:
            if self._consumer is None: # unlike kafka producer nature that accepts one-shot sends, consumers needs to be running to be able to consume as a group, we're also manually committing and kafka will not need to rebalance consumer groups
                await self.start()
                if self._consumer is None: # if it is still none, that means connection failed, so return an empty list instead
                    return [] # found this from yoloing (dry running) consumer_daemon.py lmao
                    """
                    2026-09-13 18:44:05,371 [ERROR] (Apollo) Error while starting Kafka Consumer: KafkaConnectionError: Unable to bootstrap from [('nopeudontgettoseehost', noporteithersrryevenifitsfine, <AddressFamily.AF_UNSPEC: 0>)]
                    2026-09-13 18:44:05,371 [ERROR] (Apollo) Error while getting batch from Kafka Consumer: 'NoneType' object has no attribute 'getmany'
                    """

            return_batch: list[ConsumerRecord] = []
            batch: dict[TopicPartition, list[ConsumerRecord]] = await self._consumer.getmany(max_records=max_records, timeout_ms=timeout_ms) # getmany() returns dict[TopicPartition, list[ConsumerRecord]]
            for topic_partition, messages in batch.items(): # TopicPartition, list[ConsumerRecord]
                try:
                    return_batch.extend(messages) # extend adds all messages (ConsumerRecord) in the list to the return batch
                except CancelledError:
                    logger.info(f"(Apollo) Kafka Consumer get_batch() message loop was running, then was stopped by the user (KeyboardInterrupt)")
                    raise
                except Exception as e:
                    logger.error(f"(Apollo) Error while processing a partition key group messages in get_batch(), skipping key group: {e}")
                    continue
            logger.info(f"(Apollo) Kafka Consumer successfully batched {len(return_batch)} messages")
            return return_batch # return the list of ConsumerRecord objects
        except CancelledError:
            logger.info(f"(Apollo) Kafka Consumer get_batch() was running, then was stopped by the user (KeyboardInterrupt)")
            raise
        except Exception as e:
            logger.error(f"(Apollo) Error while getting batch from Kafka Consumer: {e}")
            return []

    """
        asynchronously commits offsets for all messages pulled so far to ensure at-least-once delivery
        arguments: self
        EXPECTED TO return: None
    """
    async def commit(self) -> None:
        try:
            if self._consumer is None:
                raise Exception("Kafka Consumer is not even initialized")
            await self._consumer.commit() # committing the offset manually (as we disabled auto commit in constructor above)
            logger.info("(Apollo) Kafka Consumer offset committed successfully")
        except CancelledError:
            logger.info("(Apollo) Kafka Consumer commit() was running, then was stopped by the user (KeyboardInterrupt)")
            raise
        except Exception as e:
            logger.error(f"(Apollo) Error while committing offset from Kafka Consumer: {e}")
            return

# ----------------------------------------------------------------------------------------------------------------------------------------------------------

if __name__ == "__main__":
    pass