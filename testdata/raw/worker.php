<?php

require __DIR__ . '/vendor/autoload.php';

use Google\Protobuf\Any;
use Google\Rpc\BadRequest;
use Google\Rpc\BadRequest\FieldViolation;
use Google\Rpc\Status;
use Spike\Message;

$calls = 0;
$handler = static function (array $request) use (&$calls): array {
    ++$calls;
    if ($request['method'] !== '/spike.Echo/Call') {
        return ['error' => ['code' => 12, 'message' => 'unknown method']];
    }
    $message = new Message();
    $message->mergeFromString($request['body']);

    if ($message->getTitle() === 'throw') {
        throw new RuntimeException('spike exception');
    }
    if ($message->getTitle() === 'bad response') {
        return ['body' => false];
    }
    if ($message->getTitle() === 'bad code') {
        return ['error' => ['code' => 17, 'message' => 'invalid code']];
    }
    if ($message->getTitle() === 'bad status') {
        $status = new Status(['code' => 3, 'message' => 'different']);
        return ['error' => ['code' => 3, 'message' => 'expected', 'status_bin' => $status->serializeToString()]];
    }
    if ($message->getTitle() === 'bad error') {
        return ['error' => 'not an array'];
    }
    if ($message->getTitle() === '') {
        $detail = new BadRequest(['field_violations' => [new FieldViolation([
            'field' => 'title', 'description' => 'required',
        ])]]);
        $any = new Any();
        $any->pack($detail);
        $status = new Status(['code' => 3, 'message' => 'title is required', 'details' => [$any]]);

        return ['error' => ['code' => 3, 'message' => 'title is required', 'status_bin' => $status->serializeToString()]];
    }
    if (($request['metadata']['authorization'][0] ?? '') !== 'Bearer spike') {
        return ['error' => ['code' => 16, 'message' => 'missing authorization']];
    }
    $message->setTitle($message->getTitle() . ': ' . $request['metadata']['authorization'][0] . ' ' . implode(',', $request['metadata']['idempotency'] ?? []) . ' calls=' . $calls);

    return ['body' => $message->serializeToString(), 'headers' => ['x-header' => ['one', 'two']], 'trailers' => ['x-trailer' => 'done']];
};

while (frankenphp_handle_request($handler)) {
    gc_collect_cycles();
}
