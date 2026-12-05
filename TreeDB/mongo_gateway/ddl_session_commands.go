package mongogateway

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func (s *Server) dropResponse(_ context.Context, command wire.Document) (wire.Document, error) {
	if s.clusterSubmitterConfigured() {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway drop is not supported in cluster mode")
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	collection, err := commandString(command, "drop")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}

	nIndexesWas := int32(1)
	if existing, openErr := s.Collections.OpenCollection(name); openErr == nil {
		nIndexesWas += int32(len(existing.MetaView().Indexes))
	} else if !errors.Is(openErr, collections.ErrCollectionNotFound) {
		return commandError(commandCodeBadValue, "BadValue", openErr.Error())
	}

	s.evictCollectionRuntimeState(name)
	dropped, err := s.Collections.DropCollection(name)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	// Evict again after drop commits so any concurrent open that populated the
	// cache before tombstones became visible cannot leave a stale handle behind.
	s.evictCollectionRuntimeState(name)
	if !dropped {
		return commandError(commandCodeNamespaceNotFound, "NamespaceNotFound", "ns not found: "+name)
	}
	return marshalDocument(bson.D{
		{Key: "ns", Value: name},
		{Key: "nIndexesWas", Value: nIndexesWas},
		{Key: "ok", Value: 1.0},
	})
}

func (s *Server) dropDatabaseResponse(_ context.Context, command wire.Document) (wire.Document, error) {
	if s.clusterSubmitterConfigured() {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway dropDatabase is not supported in cluster mode")
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if strings.TrimSpace(db) == "" {
		return commandError(commandCodeBadValue, "BadValue", "$db must be non-empty")
	}
	metas, err := s.Collections.ListCollections()
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	prefix := db + "."
	for _, meta := range metas {
		if !strings.HasPrefix(meta.Name, prefix) {
			continue
		}
		s.evictCollectionRuntimeState(meta.Name)
		if _, err := s.Collections.DropCollection(meta.Name); err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		s.evictCollectionRuntimeState(meta.Name)
	}
	s.Collections.EmitDropDatabaseChangeEvent(db)
	return marshalDocument(bson.D{
		{Key: "dropped", Value: db},
		{Key: "ok", Value: 1.0},
	})
}

func validateRenameCollectionCommand(command wire.Document) error {
	elements, err := bson.Raw(command).Elements()
	if err != nil {
		return err
	}
	for _, elem := range elements {
		key, err := elem.KeyErr()
		if err != nil {
			return err
		}
		switch key {
		case "renameCollection", "to", "dropTarget",
			"$db", "$clusterTime", "$readPreference", "lsid", "comment", "writeConcern",
			"apiVersion", "apiStrict", "apiDeprecationErrors":
			continue
		default:
			return fmt.Errorf("Mongo gateway renameCollection does not support option %q", key)
		}
	}
	return nil
}

func parseRenameNamespace(ns string) (string, error) {
	idx := strings.IndexByte(ns, '.')
	if idx <= 0 || idx >= len(ns)-1 {
		return "", fmt.Errorf("invalid namespace %q: expected <db>.<collection>", ns)
	}
	db := ns[:idx]
	collection := ns[idx+1:]
	if strings.HasPrefix(collection, "system.") || strings.ContainsAny(collection, "\x00$") {
		return "", fmt.Errorf("invalid namespace %q: system or reserved collection name is not allowed", ns)
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return "", err
	}
	return name, nil
}

func (s *Server) renameCollectionResponse(_ context.Context, command wire.Document) (wire.Document, error) {
	if s.clusterSubmitterConfigured() {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway renameCollection is not supported in cluster mode")
	}
	if s.Collections == nil {
		return commandError(commandCodeBadValue, "BadValue", "Mongo gateway collection manager is not configured")
	}
	if doc, rejected, err := rejectTransactionalCommand(command, "renameCollection"); rejected {
		return doc, err
	}
	if err := validateRenameCollectionCommand(command); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if db != "admin" {
		return commandError(commandCodeBadValue, "BadValue", "renameCollection may only be run against the admin database")
	}
	fromNS, err := commandString(command, "renameCollection")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	toNS, err := commandString(command, "to")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	dropTarget, err := optionalBoolField(command, "dropTarget")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	fromName, err := parseRenameNamespace(fromNS)
	if err != nil {
		return commandError(commandCodeInvalidNamespace, "InvalidNamespace", err.Error())
	}
	toName, err := parseRenameNamespace(toNS)
	if err != nil {
		return commandError(commandCodeInvalidNamespace, "InvalidNamespace", err.Error())
	}
	if fromName == toName {
		return commandError(commandCodeIllegalOperation, "IllegalOperation", "cannot rename collection to itself")
	}

	// Evict caches and coalescers before rename so pending buffered writes are
	// drained before catalog mutation, but preserve ordinary cursors until the
	// rename commits (or returns an accepted/ambiguous commit error) so a
	// rejected rename never breaks unrelated open cursors.
	s.evictCollectionCacheAndCoalescers(fromName)
	s.evictCollectionCacheAndCoalescers(toName)
	err = s.Collections.RenameCollection(fromName, toName, dropTarget)
	if err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, collections.ErrCommitAmbiguous) {
		s.evictCollectionRuntimeState(fromName)
		s.evictCollectionRuntimeState(toName)
	} else {
		s.evictCollectionCacheAndCoalescers(fromName)
		s.evictCollectionCacheAndCoalescers(toName)
	}
	if err != nil {
		switch {
		case errors.Is(err, collections.ErrCollectionNotFound):
			return commandError(commandCodeNamespaceNotFound, "NamespaceNotFound", "source namespace does not exist: "+fromName)
		case errors.Is(err, collections.ErrCollectionExists):
			return commandError(commandCodeNamespaceExists, "NamespaceExists", "target namespace already exists: "+toName)
		case errors.Is(err, collections.ErrRenameCollectionUnsupported):
			return commandError(commandCodeCommandNotSupported, "CommandNotSupported", err.Error())
		default:
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
	}
	return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
}

func (s *Server) evictCollectionRuntimeState(name string) {
	s.evictCollectionCacheAndCoalescers(name)
	s.evictCollectionOrdinaryCursors(name)
}

func (s *Server) evictCollectionOrdinaryCursors(name string) {
	if s.cursorCount.Load() > 0 {
		s.cursorMu.Lock()
		for id, cur := range s.cursors {
			if cur != nil && cur.ns == name && cur.changeStream == nil {
				s.deleteCursorLocked(id)
			}
		}
		s.cursorMu.Unlock()
	}
}

func (s *Server) evictCollectionCacheAndCoalescers(name string) {
	s.invalidateCollectionCache(name)
	s.updateMu.Lock()
	if c := s.updateCoalescers[name]; c != nil {
		delete(s.updateCoalescers, name)
		s.updateMu.Unlock()
		c.stop()
	} else {
		s.updateMu.Unlock()
	}
	s.insertMu.Lock()
	if c := s.insertCoalescers[name]; c != nil {
		delete(s.insertCoalescers, name)
		s.insertMu.Unlock()
		c.stop()
	} else {
		s.insertMu.Unlock()
	}
}

func listCommandsResponse() (wire.Document, error) {
	names := make([]string, 0, len(mongoGatewaySupportedCommands))
	for name := range mongoGatewaySupportedCommands {
		names = append(names, name)
	}
	sort.Strings(names)
	commandsDoc := make(bson.D, 0, len(names))
	for _, name := range names {
		commandsDoc = append(commandsDoc, bson.E{
			Key:   name,
			Value: bson.D{{Key: "help", Value: "TreeDB MongoDB gateway command"}},
		})
	}
	return marshalDocument(bson.D{
		{Key: "commands", Value: commandsDoc},
		{Key: "ok", Value: 1.0},
	})
}

func startSessionResponse() (wire.Document, error) {
	var uuid [16]byte
	if _, err := rand.Read(uuid[:]); err != nil {
		return commandError(commandCodeBadValue, "BadValue", "failed to generate session UUID")
	}
	uuid[6] = (uuid[6] & 0x0f) | 0x40
	uuid[8] = (uuid[8] & 0x3f) | 0x80
	return marshalDocument(bson.D{
		{Key: "id", Value: bson.D{{Key: "id", Value: bson.Binary{Subtype: 0x04, Data: uuid[:]}}}},
		{Key: "timeoutMinutes", Value: mongoGatewayCapabilityManifest.Advertised.LogicalSessionTimeoutMinutes},
		{Key: "ok", Value: 1.0},
	})
}

func refreshSessionsResponse(command wire.Document) (wire.Document, error) {
	if _, ok := bson.Raw(command).Lookup("refreshSessions").ArrayOK(); !ok {
		return commandError(commandCodeFailedToParse, "FailedToParse", "refreshSessions must be an array")
	}
	return marshalDocument(bson.D{{Key: "ok", Value: 1.0}})
}
