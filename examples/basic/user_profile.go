package main

import "github.com/espen7/writeback/pkg/writeback"

//go:generate go run ../../cmd/dirtygen -type=UserProfile

// UserSettings demonstrates a nested composite struct serialized lazily as JSON on flush.
type UserSettings struct {
	SoundOn bool             `json:"sound_on"`
	Lang    string           `json:"lang,omitempty"`
	Tags    []string         `json:"tags,omitempty"`
	Counts  map[string]int64 `json:"counts,omitempty"`
}

// UserProfile is a sample entity managed by writeback and dirtygen.
//
//writeback:entity table=user_profile
type UserProfile struct {
	userID   int64        `db:"user_id,pk"`
	name     string       `db:"name"`
	level    int32        `db:"level"`
	gold     int64        `db:"gold"`
	settings UserSettings `db:"settings" codec:"json"`

	dirty writeback.BitSet
}

// NewUserProfile creates a new UserProfile entity.
func NewUserProfile(userID int64, name string) *UserProfile {
	return &UserProfile{
		userID:   userID,
		name:     name,
		level:    1,
		settings: UserSettings{SoundOn: true, Lang: "en"},
		dirty:    writeback.NewBitSet(len(userProfileSchema.Fields)),
	}
}

func (e *UserProfile) UserID() int64          { return e.userID }
func (e *UserProfile) Name() string           { return e.name }
func (e *UserProfile) Level() int32           { return e.level }
func (e *UserProfile) Gold() int64            { return e.gold }
func (e *UserProfile) Settings() UserSettings { return e.settings }
