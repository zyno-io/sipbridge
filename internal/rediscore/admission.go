package rediscore

import (
	"context"
	"sipbridge/internal/admissionconfig"
	"strconv"

	"github.com/redis/go-redis/v9"
)

const (
	PendingAdmissionLimit = admissionconfig.DefaultPending
	SourceAdmissionLimit  = admissionconfig.DefaultSource
)

// AdmissionCapacityError preserves a fixed reason for a definite capacity refusal.
type AdmissionCapacityError struct{ Reason string }

func (e *AdmissionCapacityError) Error() string { return "native admission capacity: " + e.Reason }
func (e *AdmissionCapacityError) Unwrap() error { return ErrCapacity }

// PendingAdmissionUsage samples the worker's existing admission counters off
// the request path. Source identities are discarded as each page is read.
func (s *Store) PendingAdmissionUsage(ctx context.Context, instance string) (pending, maxSource int, err error) {
	if !reference(instance) {
		return 0, 0, ErrCorrupt
	}
	prefix := "admission:" + instance + ":"
	pending, err = s.client.HGet(ctx, s.capacityKey(), prefix+"pending").Int()
	if err == redis.Nil {
		return 0, 0, nil
	}
	if err != nil || pending < 0 {
		return 0, 0, ErrCorrupt
	}
	var cursor uint64
	for {
		fields, next, scanErr := s.client.HScan(ctx, s.capacityKey(), cursor, prefix+"source:*", 256).Result()
		if scanErr != nil {
			return 0, 0, scanErr
		}
		if len(fields)%2 != 0 {
			return 0, 0, ErrCorrupt
		}
		for index := 1; index < len(fields); index += 2 {
			count, parseErr := strconv.Atoi(fields[index])
			if parseErr != nil || count < 1 {
				return 0, 0, ErrCorrupt
			}
			maxSource = max(maxSource, count)
		}
		if next == 0 {
			return pending, maxSource, nil
		}
		cursor = next
	}
}

// AdmissionClass identifies the new-work limit charged to an instance. The
// charge stays with the admitting instance, independent of timer execution.
type AdmissionClass string

const (
	AdmissionPending       AdmissionClass = "pending"
	AdmissionInbound       AdmissionClass = "inbound"
	AdmissionOutbound      AdmissionClass = "outbound"
	AdmissionRefusal       AdmissionClass = "refusal"
	AdmissionNativeRefusal AdmissionClass = "nativerefusal"
	AdmissionStandalone    AdmissionClass = "standalone"
)

type Admission struct {
	Instance string
	Class    AdmissionClass
	Source   string
}

func (a Admission) valid(create bool) bool {
	if a == (Admission{}) {
		return !create
	}
	if create {
		if !reference(a.Instance) {
			return false
		}
		switch a.Class {
		case AdmissionPending:
			return reference(a.Source)
		case AdmissionOutbound, AdmissionNativeRefusal, AdmissionStandalone:
			return a.Source == ""
		}
		return false
	}
	return a.Instance == "" && a.Source == "" && (a.Class == AdmissionInbound || a.Class == AdmissionRefusal)
}

const admissionScript = `
local admissionClasses={pending=true,inbound=true,outbound=true,refusal=true,nativerefusal=true,standalone=true}
local function admissionPlan(capacity,old,creating,retiring,instance,class,source,limits)
 local changes={}
 local priorInstance,priorClass,priorSource
 if old then
  priorInstance,priorClass,priorSource=string.match(old,'^([%w_-]+):([a-z]+):([%w_-]*)$')
  if not priorInstance or not admissionClasses[priorClass] or ((priorClass=='pending')~=(priorSource~='')) then return nil,'CORRUPT' end
  if not retiring and (class==nil or class=='' or class==priorClass) then return {value=old,changes=changes},nil end
 elseif not creating then
  if class and class~='' then return nil,'CORRUPT' end
  return {changes=changes},nil
 elseif not class or class=='' then
  return {changes=changes},nil
 end
 local pod=priorInstance or instance
 local prefix='admission:'..pod..':'
 local function count(key)
  local value=redis.call('HGET',capacity,prefix..key)
  if not value then return 0 end
  return number(value)
 end
 local function change(key,delta)
  local value=count(key)
  if not value or value+delta<0 then return 'CORRUPT' end
  local field=prefix..key
  local next=string.format('%.0f',value+delta)
  if value+delta==0 then
   if not redis.acl_check_cmd('HDEL',capacity,field) then return 'AUTHORITY' end
   changes[field]=false
  else
   if not redis.acl_check_cmd('HSET',capacity,field,next) then return 'AUTHORITY' end
   changes[field]=next
  end
 end
 local problem
 if priorClass then
  if not retiring and not (priorClass=='pending' and (class=='inbound' or class=='refusal') or priorClass=='inbound' and class=='refusal') then return nil,'CONFLICT' end
  problem=change(priorClass,-1);if problem then return nil,problem end
  if priorClass=='pending' then problem=change('source:'..priorSource,-1);if problem then return nil,problem end end
 end
 if retiring then return {changes=changes},nil end
 if creating then
  local used=count(class);if not used then return nil,'CORRUPT' end
  if not limits or not limits[class] then return nil,'CORRUPT' end
  if used>=limits[class] then return nil,'CAPACITY:'..class end
  if class=='pending' then
   local inbound,refusal,sourceUsed=count('inbound'),count('refusal'),count('source:'..source)
   if not inbound or not refusal or not sourceUsed then return nil,'CORRUPT' end
   if sourceUsed>=limits.source then return nil,'CAPACITY:per_source' end
   if inbound+used>=limits.inbound then return nil,'CAPACITY:inbound_reserve' end
   if refusal+used>=limits.refusal then return nil,'CAPACITY:refusal_reserve' end
   problem=change('source:'..source,1);if problem then return nil,problem end
  end
 end
 problem=change(class,1);if problem then return nil,problem end
 return {value=pod..':'..class..':'..(source or ''),changes=changes},nil
end
`
