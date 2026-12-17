import dataclasses
import hashlib
import json
import os
from collections.abc import Callable
from concurrent.futures import as_completed
from functools import partial
from threading import Lock, Semaphore
from typing import ClassVar, Literal

from azure.identity import (
    AzureCliCredential,
    ChainedTokenCredential,
    ManagedIdentityCredential,
    get_bearer_token_provider,
)
from dotenv import load_dotenv
from langchain_core.prompts import PromptTemplate
from openai import (
    APIConnectionError,
    APIStatusError,
    AzureOpenAI,
    ConflictError,
    ContentFilterFinishReasonError,
    InternalServerError,
    LengthFinishReasonError,
    RateLimitError,
)
from openai.types.chat.chat_completion import CompletionUsage
from openai.types.chat.parsed_chat_completion import ParsedChatCompletion
from pydantic import BaseModel, ValidationError
from tenacity import (
    RetryCallState,
    retry,
    retry_any,
    retry_if_exception,
    retry_if_exception_message,
    retry_if_exception_type,
    stop_after_attempt,
    wait_random_exponential,
)
from tiktoken import get_encoding

from ..monitoring import (
    ContextThreadPoolExecutor,
    LoggingUtil,
    TimerUtil,
    log_to_appins,
)
from ..types import (
    CONFIDENCE_RANK,
    LLMDetailedRedactionResultFormat,
    LLMRedactionResultFormat,
    LLMTextRedactionResult,
)
from .utils import RateLimiter, get_max_workers, get_worker_process_count

load_dotenv(verbose=True)

# Azure evaluates rate limits over 1 or 10 second periods, so allow at most 1s of burst
# https://learn.microsoft.com/en-us/azure/ai-foundry/openai/how-to/quota#understanding-rate-limits
RATE_LIMIT_BURST_SECONDS = 1.0
MAX_RETRY_WAIT_SECONDS = 60
_exponential_backoff = wait_random_exponential(min=1, max=MAX_RETRY_WAIT_SECONDS)


def is_transient_api_error(exception: BaseException) -> bool:
    """Whether the request failed in a way that the OpenAI SDK itself would retry.

    The SDK retries 429s, connection errors, 408, 409 and 5xx twice by default.
    With a custom retry, Azure recommends setting max_retries=0 on the client:
    https://learn.microsoft.com/en-us/azure/ai-foundry/openai/how-to/quota#rate-limit-best-practices
    """
    return isinstance(
        exception,
        (APIConnectionError, RateLimitError, ConflictError, InternalServerError),
    ) or (isinstance(exception, APIStatusError) and exception.status_code == 408)


def wait_for_retry_after(retry_state: RetryCallState) -> float:
    """Wait as long as a throttled response asks, otherwise back off exponentially."""
    exception = retry_state.outcome.exception() if retry_state.outcome else None
    headers = getattr(getattr(exception, "response", None), "headers", None) or {}
    for header, seconds_per_unit in (("retry-after-ms", 0.001), ("retry-after", 1)):
        try:
            wait = float(headers[header]) * seconds_per_unit
        except (KeyError, TypeError, ValueError):  # missing, or an HTTP date
            continue
        return min(max(wait, 0.0), MAX_RETRY_WAIT_SECONDS)
    return _exponential_backoff(retry_state)


@log_to_appins
def handle_last_retry_error(retry_state):
    LoggingUtil().log_info(
        f"All retry attempts failed: {retry_state.outcome.exception()}\n"
        "Returning None for this chunk."
    )


@log_to_appins
def update_max_tokens(retry_state):
    # Double max completions for next retry attempt, up to max of 8000
    # Only used when LengthFinishReasonError is raised
    # On the first retry the kwarg is unset, so start from the analyser's own limit
    current = (
        retry_state.kwargs.get("max_completion_tokens")
        or retry_state.args[0].config.max_tokens
        or 1000
    )
    retry_state.kwargs.update({"max_completion_tokens": min(current * 2, 32000)})
    LoggingUtil().log_info(
        f"Updating max_completion_tokens to {retry_state.kwargs['max_completion_tokens']}"
        " for next attempt."
    )


def get_chunk_id(text: str) -> str:
    """Stable ID for a chunk, so its decisions can be traced without storing the text"""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def term_key(text: str) -> str:
    """Normalise a term so it matches regardless of line breaks, as terms are matched
    in the PDF with line breaks replaced by spaces
    """
    return " ".join(text.split("\n"))


def merge_redaction_decisions(
    parsed_responses: list[tuple[int, LLMDetailedRedactionResultFormat]],
) -> tuple[tuple[dict, ...], tuple[dict, ...]]:
    """Combine per-chunk decisions into one per span, keeping the highest confidence,
    every cited clause and data subject, and each chunk's decision as an occurrence.

    :param parsed_responses: (chunk index, parsed response) for each chunk
    :return: The merged redactions and exclusions. Exclusions of spans redacted in
        another chunk are flagged with conflicts_with_redaction, since every
        occurrence of a redaction string is redacted
    """
    redactions: dict[str, dict] = {}
    exclusions: dict[str, dict] = {}
    for chunk_index, parsed in sorted(parsed_responses, key=lambda r: r[0]):
        source = {"chunk_index": chunk_index}
        for decision in parsed.redactions:
            # Merge the decision for this text span into the existing entry, or create a
            # new one if it doesn't exist
            merged = redactions.setdefault(
                decision.text,
                {
                    "text": decision.text,
                    "confidence": decision.confidence,
                    "clause_ids": [],
                    "data_subjects": [],
                    "chunk_count": 0,  # Set once every chunk is merged
                    "occurrences": [],
                },
            )
            if (
                CONFIDENCE_RANK[decision.confidence]
                > CONFIDENCE_RANK[merged["confidence"]]
            ):
                # Update the confidence if it's higher than the current confidence
                merged["confidence"] = decision.confidence

            # Update the clause IDs and data subjects with any new ones from this decision
            merged["clause_ids"] = list(
                dict.fromkeys(merged["clause_ids"] + decision.clause_ids)
            )
            merged["data_subjects"] = list(
                dict.fromkeys(merged["data_subjects"] + [decision.data_subject])
            )
            merged["occurrences"].append(source | decision.model_dump(exclude={"text"}))
        for exclusion in parsed.excluded:
            # Merge the exclusion for this text span into the existing entry, or create a
            # new one if it doesn't exist
            merged = exclusions.setdefault(
                exclusion.text,
                {
                    "text": exclusion.text,
                    "clause_ids": [],
                    # Set once every chunk is merged
                    "conflicts_with_redaction": False,
                    "chunk_count": 0,
                    "occurrences": [],
                },
            )

            # Update the clause IDs with any new ones from this exclusion
            merged["clause_ids"] = list(
                dict.fromkeys(merged["clause_ids"] + exclusion.clause_ids)
            )
            merged["occurrences"].append(
                source | exclusion.model_dump(exclude={"text"})
            )

    for merged in (*redactions.values(), *exclusions.values()):
        merged["chunk_count"] = len({o["chunk_index"] for o in merged["occurrences"]})

    # Update the conflict status for each exclusion if it exists in redactions, matching
    # on normalised text since the same term may wrap differently across chunks
    redacted_keys = {term_key(text) for text in redactions}
    for text, merged in exclusions.items():
        merged["conflicts_with_redaction"] = term_key(text) in redacted_keys

    return tuple(redactions.values()), tuple(exclusions.values())


class LLMTextAnalyserConfig(BaseModel):
    model: str
    """The LLM model to use"""
    max_tokens: int | None = 4000
    """Maximum number of tokens per completion, including reasoning tokens"""
    reasoning_effort: Literal["minimal", "low", "medium", "high"] | None = None
    """Reasoning effort for reasoning models. None uses the model's default"""
    include_rationale: bool = False
    """Ask the LLM for a reason, clause IDs and confidence for each redaction. This
    uses more completion tokens, so consider raising max_tokens"""
    request_rate_limit: int | None = None
    """Maximum number of requests per minute. Defaults to 20% of model max RPM."""
    token_rate_limit: int | None = None
    """Number of tokens allowed per minute. Defaults to 20% of model max TPM."""
    max_concurrent_requests: int | None = None
    """Number of concurrent requests to allow. Assigns the number of threads."""
    token_encoding_name: str | None = None
    """The token encoding name to use for estimating token counts"""
    n: int | None = 1
    """Number of completions to generate per prompt"""
    budget: float | None = None
    """The budget in GBP for LLM usage"""
    token_timeout: float | None = 60.0
    """The timeout in seconds for waiting on the shared token rate limit. Chunks
    from every rule queue for the shared limits, so this must outlast that queue"""
    request_timeout: float | None = 60.0
    """The timeout in seconds for acquiring the request semaphore and for waiting on
    the shared request rate limit"""

    def __init__(self, **data):
        super().__init__(**data)
        if self.token_encoding_name is None:
            if self.model.startswith("gpt-5") or self.model.startswith("gpt-4o"):
                self.token_encoding_name = "o200k_base"  # nosec: B105
            elif self.model.startswith("gpt-4") or self.model.startswith("gpt-3.5"):
                self.token_encoding_name = "cl100k_base"  # nosec: B105
            else:
                self.token_encoding_name = "p50k_base"  # nosec: B105


class LLMTextAnalyser:
    """
    Class that handles the interaction with a large-language model hosted on Azure
    """

    # Azure Foundry quota limits and cost in pence per 1M tokens - correct on 03/11/26
    OPENAI_MODELS: ClassVar[dict[str, dict[str, int]]] = {
        "gpt-5.6-luna": {
            "token_rate_limit": 3000000,  # nosec: B105
            "request_rate_limit": 3000,
            "input_cost": 16,
            "output_cost": 91,
            "cached_input_cost": 2,
            "cache_write_cost": 19,
        },
    }
    USER_PROMPT_TEMPLATE = PromptTemplate(input_variables=["chunk"], template="{chunk}")

    # Shared so that analysers running at the same time draw on one budget
    _SHARED_LIMITS: ClassVar[
        dict[tuple, tuple[Semaphore, RateLimiter, RateLimiter]]
    ] = {}
    _SHARED_LIMITS_LOCK: ClassVar[Lock] = Lock()
    _CLIENT: ClassVar[AzureOpenAI | None] = None
    _CLIENT_LOCK: ClassVar[Lock] = Lock()

    @classmethod
    def _get_client(cls) -> AzureOpenAI:
        """Get the Azure OpenAI client, which analysers share to reuse its connections."""
        with cls._CLIENT_LOCK:
            if cls._CLIENT is None:
                azure_endpoint = os.environ.get("OPENAI_ENDPOINT", None)
                credential = ChainedTokenCredential(
                    ManagedIdentityCredential(), AzureCliCredential()
                )
                token_provider = get_bearer_token_provider(
                    credential, "https://cognitiveservices.azure.com/.default"
                )
                LoggingUtil().log_info(
                    f"Establishing connection to the LLM at {azure_endpoint}"
                )
                cls._CLIENT = AzureOpenAI(
                    azure_endpoint=azure_endpoint,
                    api_version="2024-12-01-preview",
                    azure_ad_token_provider=token_provider,
                    # _analyse_text_chunk retries, so SDK retries would multiply attempts
                    max_retries=0,
                )
        return cls._CLIENT

    def __init__(
        self,
        config: LLMTextAnalyserConfig,
    ):
        self.lock = Lock()
        self.config: LLMTextAnalyserConfig = config
        self.llm = self._get_client()

        # Validates and sets input_token_cost, completion_token_cost, token_rate_limit and request_rate_limit
        self._set_model_details()

        # Validate and set max concurrent requests
        self._set_workers(self.config.max_concurrent_requests)
        self.request_semaphore, self.request_rate_limiter, self.token_rate_limiter = (
            self._get_shared_limits()
        )

        self.input_token_count = 0
        self.cached_input_token_count = 0
        self.cache_write_token_count = 0
        self.reasoning_token_count = 0
        self.completion_token_count = 0
        self.total_token_count = 0
        self.total_cost = 0.0  # Total cost of LLM calls in GBP

    def _get_shared_limits(self) -> tuple[Semaphore, RateLimiter, RateLimiter]:
        """Get the concurrency and rate limits shared by analysers with the same settings."""
        config = self.config
        key = (
            config.model,
            config.max_concurrent_requests,
            config.request_rate_limit,
            config.token_rate_limit,
            config.token_timeout,
        )
        with self._SHARED_LIMITS_LOCK:
            if key not in self._SHARED_LIMITS:
                self._SHARED_LIMITS[key] = (
                    Semaphore(config.max_concurrent_requests),
                    RateLimiter(config.request_rate_limit, RATE_LIMIT_BURST_SECONDS),
                    RateLimiter(config.token_rate_limit, RATE_LIMIT_BURST_SECONDS),
                )
            return self._SHARED_LIMITS[key]

    @log_to_appins
    def _set_model_details(self):
        # The share of the deployment's quota that this app instance may use. Each
        # worker process enforces its own limits, so the share is split between them
        instance_quota_allocation = (
            float(os.environ.get("LLM_QUOTA_ALLOCATION") or 0.5)
            / get_worker_process_count()
        )
        try:
            # Get specified model
            model_details = self.OPENAI_MODELS[self.config.model]
            # The deployment's limits, which the environment overrides for its capacity
            max_token_rate_limit = int(
                os.environ.get("LLM_TOKEN_RATE_LIMIT")
                or model_details["token_rate_limit"]
            )
            max_request_rate_limit = int(
                os.environ.get("LLM_REQUEST_RATE_LIMIT")
                or model_details["request_rate_limit"]
            )

            # Set cost per token in GBP
            multiplier = 1e-8
            self.input_token_cost = model_details["input_cost"] * multiplier
            self.completion_token_cost = model_details["output_cost"] * multiplier
            self.cached_input_token_cost = (
                model_details["cached_input_cost"] * multiplier
            )
            self.cache_write_token_cost = model_details["cache_write_cost"] * multiplier

            # Validate and set token rate limit per minute
            default_token_rate_limit = int(
                max_token_rate_limit * instance_quota_allocation
            )

            token_limit = self.config.token_rate_limit
            if token_limit is not None:
                if token_limit < 1:
                    self.config.token_rate_limit = default_token_rate_limit
                if token_limit > max_token_rate_limit:
                    self.config.token_rate_limit = max_token_rate_limit
                    LoggingUtil().log_info(
                        f"Token rate limit for model {self.config.model} exceeds maximum. "
                        f"Setting to maximum of {self.config.token_rate_limit} tokens per minute."
                    )
            else:  # default to the instance's share of the max token rate limit
                self.config.token_rate_limit = default_token_rate_limit

            default_request_rate_limit = int(
                max_request_rate_limit * instance_quota_allocation
            )

            # Validate and set request rate limit per minute
            req_limit = self.config.request_rate_limit
            if req_limit is not None:
                if req_limit < 1:
                    self.config.request_rate_limit = default_request_rate_limit
                if req_limit > max_request_rate_limit:
                    self.config.request_rate_limit = max_request_rate_limit
                    LoggingUtil().log_info(
                        f"Request rate limit for model {self.config.model} exceeds maximum. "
                        f"Setting to maximum of {self.config.request_rate_limit} requests per minute."
                    )
            else:  # default to the instance's share of the max request rate limit
                self.config.request_rate_limit = default_request_rate_limit
        except KeyError:
            raise ValueError(f"Model {self.config.model} is not supported.")

    def _set_workers(self, n: int | None = None) -> int:
        """Determine the number of worker threads to use, capped at 32 or
        (os.cpu_count() or 1) + 4."""
        self.config.max_concurrent_requests = get_max_workers(
            n, env_var="LLM_MAX_WORKERS"
        )

    @log_to_appins
    def _num_tokens_consumed(
        self,
        api_messages: str,
    ):
        """
        Estimate the prompt tokens in a request to the LLM

        Based on https://github.com/openai/openai-cookbook/blob/970d8261fbf6206718fe205e88e37f4745f9cf76/examples/api_request_parallel_processor.py#L339
        """
        encoding = get_encoding(self.config.token_encoding_name)
        n_tokens = 0
        try:
            for message in api_messages:
                n_tokens += 4  # every message follows <im_start>{role/name}\n{content}<im_end>\n
                for key, value in message.items():
                    n_tokens += len(encoding.encode(value))
                    if key == "name":  # if there's a name, the role is omitted
                        n_tokens += -1  # role is always required and always 1 token
            n_tokens += 2  # every reply is primed with <im_start>assistant
            return n_tokens
        except Exception as e:  # noqa: BLE001
            LoggingUtil().log_exception_with_message(
                "An error occurred while counting tokens:", e
            )
            return 0

    def create_api_message(
        self,
        system_prompt: str,
        user_prompt: str,
    ) -> list[dict]:
        return [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ]

    def invoke_chain(
        self,
        api_messages: str,
        response_format: BaseModel,
        max_completion_tokens: int | None = None,
    ) -> ParsedChatCompletion:
        kwargs = {
            "model": self.config.model,
            "messages": api_messages,
            "response_format": response_format,
            "max_completion_tokens": max_completion_tokens,
        }
        if self.config.reasoning_effort:
            kwargs["reasoning_effort"] = self.config.reasoning_effort

        return self.llm.chat.completions.parse(**kwargs)

    @log_to_appins
    # Retry transient API errors and bad responses, honouring Retry-After when throttled
    # https://learn.microsoft.com/en-us/azure/ai-foundry/openai/how-to/quota#rate-limit-best-practices
    @retry(
        retry=retry_any(
            retry_if_exception(is_transient_api_error),
            retry_if_exception_type(
                (
                    TimeoutError,  # Timeout while waiting for the semaphore or rate limit
                    LengthFinishReasonError,  # LLM response truncated due to length
                    ContentFilterFinishReasonError,  # LLM response blocked by content filter
                    ValidationError,  # LLM response could not be parsed into expected format
                )
            ),
            retry_if_exception_message(  # LLM response parsing errors
                "'str' object has no attribute 'choices'"
            ),
        ),
        wait=wait_for_retry_after,
        stop=stop_after_attempt(10),
        before_sleep=lambda retry_state: LoggingUtil().log_info(
            "Retrying LLM analysis..."
        ),
        retry_error_callback=handle_last_retry_error,
        after=lambda retry_state: (
            update_max_tokens(retry_state)
            if isinstance(retry_state.outcome.exception(), LengthFinishReasonError)
            else None
        ),
    )
    def _analyse_text_chunk(
        self,
        system_prompt: str,
        user_prompt: str,
        max_completion_tokens: int | None = None,
        chunk_id: str | None = None,
    ) -> tuple[ParsedChatCompletion, list[str]]:
        """Redact a single chunk of text using the LLM."""
        # Chunk hash to distinguish between messages when multithreading
        chunk_hash_string = f"(chunk ID {chunk_id})"

        # Set completion tokens
        if max_completion_tokens is None:
            max_completion_tokens = self.config.max_tokens

        # Azure counts generated tokens towards the rate limit, so reserve the full
        # completion allowance and refund what is unused once the usage is known
        # https://learn.microsoft.com/en-us/azure/ai-foundry/openai/how-to/quota#understanding-rate-limits
        api_messages = self.create_api_message(system_prompt, user_prompt)
        completion_allowance = self.config.n * max_completion_tokens
        estimated_tokens = (
            self._num_tokens_consumed(api_messages) + completion_allowance
        )

        # Acquire request semaphore
        thread_available = self.request_semaphore.acquire(
            timeout=self.config.request_timeout
        )  # returns True if acquired, False on timeout
        if not thread_available:
            exception = TimeoutError(
                f"{chunk_hash_string} Timeout while waiting for request semaphore to be available."
            )
            LoggingUtil().log_exception(exception)
            raise TimeoutError

        try:
            # Wait while holding a permit, so that requests are sent at the paced times
            try:
                self.request_rate_limiter.wait(timeout=self.config.request_timeout)
                self.token_rate_limiter.wait(
                    estimated_tokens, timeout=self.config.token_timeout
                )
            except TimeoutError as te:
                LoggingUtil().log_exception_with_message(
                    f"{chunk_hash_string} Timeout while waiting for the rate limit:",
                    te,
                )
                raise

            # Invoke LLM
            try:
                LoggingUtil().log_audit(
                    f"{chunk_hash_string} The following messages were sent to the LLM: {api_messages}"
                )
                response_format = (
                    LLMDetailedRedactionResultFormat
                    if self.config.include_rationale
                    else LLMRedactionResultFormat
                )

                response = self.invoke_chain(
                    api_messages, response_format, max_completion_tokens
                )
                usage = response.usage
                LoggingUtil().log_info(
                    f"{chunk_hash_string} LLM response received, usage {usage}"
                )

                response_cleaned: (
                    LLMRedactionResultFormat | LLMDetailedRedactionResultFormat
                ) = response.choices[0].message.parsed
                redaction_strings = response_cleaned.redaction_strings
                # Response contains potentially sensitive information, so keep out of App Insights
                LoggingUtil().log_audit(
                    f"{chunk_hash_string} LLM response received: {response_cleaned}"
                )
                return response, redaction_strings
            except LengthFinishReasonError as lfe:
                LoggingUtil().log_exception_with_message(
                    f"{chunk_hash_string} The LLM response was truncated due to length"
                    f" (completion tokens: {self.config.max_tokens}):",
                    lfe,
                )
                if lfe.completion and lfe.completion.usage:
                    usage = lfe.completion.usage
                else:
                    usage = None
                raise
            except Exception as e:
                LoggingUtil().log_exception_with_message(
                    f"{chunk_hash_string} An error occurred while processing the chunk:",
                    e,
                )
                usage = None
                raise
            finally:
                # Update token counts and costs
                with self.lock:
                    self._compute_costs(usage)
                # Without usage, the generated tokens are unknown, so nothing is refunded
                if usage is not None:
                    self.token_rate_limiter.refund(
                        completion_allowance - usage.completion_tokens
                    )

        finally:
            # Release request semaphore
            self.request_semaphore.release()

    def _compute_costs(self, usage: CompletionUsage = None):
        if usage is None:
            return

        prompt_details = getattr(usage, "prompt_tokens_details", None)
        completion_details = getattr(usage, "completion_tokens_details", None)
        cached = getattr(prompt_details, "cached_tokens", None) or 0
        cache_write = getattr(prompt_details, "cache_write_tokens", None) or 0
        reasoning = getattr(completion_details, "reasoning_tokens", None) or 0

        self.input_token_count += usage.prompt_tokens
        self.completion_token_count += usage.completion_tokens
        self.total_token_count += usage.total_tokens
        self.cached_input_token_count += cached
        self.cache_write_token_count += cache_write
        self.reasoning_token_count += reasoning

        self.total_cost += (
            self.input_token_cost * (usage.prompt_tokens - cached - cache_write)
            + self.completion_token_cost * usage.completion_tokens
            + self.cached_input_token_cost * cached
            + self.cache_write_token_cost * cache_write
        )

    def _check_budget(self):
        # Check budget after each request
        if self.config.budget and self.total_cost >= self.config.budget:
            raise RuntimeError(
                f"Budget of £{self.config.budget:.2f} exceeded with total cost "
                f"£{self.total_cost:.2f}. Stopping further requests."
            )

    @log_to_appins
    def analyse_text(
        self,
        system_prompt: str,
        text_chunks: list[str],
    ) -> LLMTextRedactionResult:
        """Analyse multiple text chunks for redaction in parallel using the LLM.

        Based on https://github.com/mahmoudhage21/Parallel-LLM-API-Requester/blob/main/src/Parallel_LLM_API_Requester.py
        """
        chunk_count = len(text_chunks)
        character_count = sum(len(chunk) for chunk in text_chunks)
        word_count = sum(
            len([x.strip() for x in chunk.split(" ")]) for chunk in text_chunks
        )
        with TimerUtil() as timer:
            user_prompts = [
                self.USER_PROMPT_TEMPLATE.format(chunk=chunk) for chunk in text_chunks
            ]
            chunk_ids = [get_chunk_id(chunk) for chunk in text_chunks]
            chunks_to_log = [
                {"chunk_index": i, "chunk_id": chunk_id, "chunk": chunk}
                for i, (chunk_id, chunk) in enumerate(zip(chunk_ids, text_chunks))
            ]
            LoggingUtil().log_audit(
                f"The following text chunks will be processed: {json.dumps(chunks_to_log, indent=4)}"
            )

            # Initialise LLM interface
            request_counter = 0
            text_to_redact = []
            responses: list[tuple[int, ParsedChatCompletion]] = []
            # Chunks left unprocessed when the budget is exceeded stay "skipped"
            chunk_statuses = ["skipped"] * chunk_count

            def record_chunk_result(
                chunk_index: int,
                get_result: Callable[[], tuple[ParsedChatCompletion, list[str]]],
            ) -> None:
                try:
                    response, redaction_strings = get_result()
                    responses.append((chunk_index, response))
                    text_to_redact.extend(redaction_strings)
                    chunk_statuses[chunk_index] = "ok"
                except Exception as e:  # noqa: BLE001
                    chunk_statuses[chunk_index] = "failed"
                    LoggingUtil().log_exception_with_message(
                        f"Error processing chunk {chunk_index} ({chunk_ids[chunk_index]})",
                        e,
                    )

            # Check max concurrent requests
            if self.config.max_concurrent_requests > 32:
                self._set_workers(self.config.max_concurrent_requests)
                LoggingUtil().log_info(
                    "Max concurrent requests exceeds maximum."
                    f" Setting to {self.config.max_concurrent_requests}."
                )

            # Set max workers to the minimum of max_concurrent_requests and number of chunks
            max_workers = min(self.config.max_concurrent_requests, chunk_count)
            LoggingUtil().log_info(
                f"Starting text analysis on {chunk_count} chunks with {max_workers} "
                "workers."
            )
            if max_workers == 0:
                LoggingUtil().log_info(
                    "No text chunks to process. Returning empty result."
                )
            elif max_workers == 1:
                # Process chunks sequentially if only one worker is allowed
                for chunk_index, user_prompt in enumerate(user_prompts):
                    request_counter += 1
                    record_chunk_result(
                        chunk_index,
                        partial(
                            self._analyse_text_chunk,
                            system_prompt,
                            user_prompt,
                            chunk_id=chunk_ids[chunk_index],
                        ),
                    )

                    # Check budget after each request
                    try:
                        self._check_budget()
                    except RuntimeError as re:
                        LoggingUtil().log_exception(re)
                        break
            else:
                with ContextThreadPoolExecutor(max_workers=max_workers) as executor:
                    # Submit tasks to the executor
                    future_to_chunk_index = {
                        executor.submit(
                            self._analyse_text_chunk,
                            system_prompt,
                            user_prompt,
                            chunk_id=chunk_ids[chunk_index],
                        ): chunk_index
                        for chunk_index, user_prompt in enumerate(user_prompts)
                    }
                    for future in as_completed(future_to_chunk_index):
                        request_counter += 1
                        record_chunk_result(
                            future_to_chunk_index[future], future.result
                        )

                        # Check budget after each request
                        try:
                            self._check_budget()
                        except RuntimeError as re:
                            LoggingUtil().log_exception(re)
                            break

            # Remove duplicates
            text_to_redact_cleaned = tuple(dict.fromkeys(text_to_redact))
            redaction_decisions, excluded_decisions = (
                merge_redaction_decisions(
                    [
                        (i, response.choices[0].message.parsed)
                        for i, response in responses
                    ]
                )
                if self.config.include_rationale
                else ((), ())
            )
            chunk_summaries = tuple(
                {"chunk_index": i, "chunk_id": chunk_id, "status": status}
                for i, (chunk_id, status) in enumerate(zip(chunk_ids, chunk_statuses))
            )

        # Collect metrics
        metadata = LLMTextRedactionResult.LLMResultMetadata(
            request_count=request_counter,
            input_token_count=self.input_token_count,
            completion_token_count=self.completion_token_count,
            total_token_count=self.total_token_count,
            total_cost=self.total_cost,
            cached_input_token_count=self.cached_input_token_count,
            cache_write_token_count=self.cache_write_token_count,
            reasoning_token_count=self.reasoning_token_count,
            failed_chunk_count=chunk_statuses.count("failed"),
        )
        run_metrics = {
            "llm_analysis_time": timer.elapsed_time,
            "llm_character_count": character_count,
            "llm_approx_text_word_count": word_count,
            "llm_text_chunk_count": chunk_count,
            "llm_metadata": dataclasses.asdict(metadata),
        }
        result = LLMTextRedactionResult(
            rule_name="",
            run_metrics=run_metrics,
            redaction_strings=text_to_redact_cleaned,
            metadata=metadata,
            redaction_decisions=redaction_decisions,
            excluded_decisions=excluded_decisions,
            chunk_summaries=chunk_summaries,
        )

        return result
