package yandex

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	mrand "math/rand"
	"slices"
	"time"
	"unicode/utf16"
)

// boardsLook is who a side of a board is to the board: a guest's name and the
// browser the guest came with.
type boardsLook struct {
	name    string
	browser boardsBrowser
}

// newBoardsLook draws the look of a side of a board. With a seed, a secret of
// the channel (transport.TransportConfig.LookSeed), it is the same at every
// start: the same person comes back to the board, with the same browser, and
// nobody can work out from the board's hash who that will be. Without one it
// is a new person every time.
func newBoardsLook(seed, hash string, exit bool) boardsLook {
	from := mrand.Int63()
	if seed != "" {
		mac := hmac.New(sha256.New, []byte(seed))
		fmt.Fprintf(mac, "board %s, exit %v", hash, exit)
		from = int64(binary.BigEndian.Uint64(mac.Sum(nil)))
	}
	rng := mrand.New(mrand.NewSource(from))
	return boardsLook{name: guestName(rng, exit), browser: newBoardsBrowser(rng, time.Now())}
}

// The name a side joins the board under, as a guest. It used to be "guest_"
// and six hex digits, a new one at every sign-in and the same pattern on every
// board of every OpenFlux, and the pattern stands in the public code. Now it
// is a first name, half the time with a surname, as a guest types it in.
//
// A side tells its own arrival, and (among other signs) the echo of its own
// packets, by this name (handleParticipantConnected, readPacketObjects): the
// other side under the same name would not be heard. So the exit takes its
// first name from one list and the client from the other. An older build and
// the JS port are still guest_<hex>, which is in neither.
type guestNames struct{ men, women []string }

var (
	exitGuestNames = guestNames{
		men: []string{"Александр", "Андрей", "Артём", "Виктор", "Денис", "Евгений", "Илья", "Кирилл",
			"Максим", "Никита", "Олег", "Роман", "Сергей", "Тимур", "Юрий"},
		women: []string{"Алина", "Анна", "Вера", "Дарья", "Екатерина", "Жанна", "Инна", "Ксения",
			"Людмила", "Марина", "Надежда", "Ольга", "Полина", "Светлана", "Юлия"},
	}
	clientGuestNames = guestNames{
		men: []string{"Алексей", "Антон", "Борис", "Владимир", "Григорий", "Дмитрий", "Иван", "Константин",
			"Леонид", "Михаил", "Николай", "Павел", "Руслан", "Станислав", "Фёдор"},
		women: []string{"Алёна", "Анастасия", "Валентина", "Виктория", "Галина", "Диана", "Елена", "Ирина",
			"Кристина", "Лариса", "Мария", "Наталья", "Оксана", "Софья", "Татьяна"},
	}
	// A woman's is the same with an "а" at the end, for every one of these.
	guestSurnames = []string{"Иванов", "Смирнов", "Кузнецов", "Попов", "Васильев", "Петров", "Соколов",
		"Михайлов", "Новиков", "Фёдоров", "Морозов", "Волков", "Алексеев", "Лебедев", "Семёнов", "Егоров",
		"Павлов", "Козлов", "Степанов", "Николаев", "Орлов", "Андреев", "Макаров", "Никитин", "Захаров",
		"Зайцев", "Соловьёв", "Борисов", "Яковлев", "Григорьев", "Романов", "Воробьёв", "Сергеев", "Кузьмин",
		"Фролов", "Дмитриев", "Королёв", "Гусев", "Киселёв", "Ильин"}
)

// guestName draws a name for a side: the exit's, or the client's (which is
// also what a check of a board goes by).
func guestName(rng *mrand.Rand, exit bool) string {
	side := clientGuestNames
	if exit {
		side = exitGuestNames
	}
	first, ending := side.men, ""
	if rng.Intn(2) == 0 {
		first, ending = side.women, "а"
	}
	name := first[rng.Intn(len(first))]
	if rng.Intn(2) == 0 {
		name += " " + guestSurnames[rng.Intn(len(guestSurnames))] + ending
	}
	return name
}

// SetExit says which side of the tunnel the carrier is, before Start. Without
// it a carrier is a client.
func (t *BoardsTransport) SetExit(exit bool) {
	hash := extractBoardsHash(t.url)
	t.look = newBoardsLook(t.lookSeed, hash, exit)
	t.slotMu.Lock()
	t.slots = newBoardsSlots(t.lookSeed, hash, exit, 0)
	t.slotMu.Unlock()
}

// boardsSlotSet is the permanent blocks of a side of a board (see
// boardsSlots): their ids, where the top left one stands (the rest in rows of
// four), and which one the next packet goes into.
type boardsSlotSet struct {
	seed, hash string
	exit       bool
	round      int // how many sets this side has given up (slotsDropped)

	ids  []string
	x, y int
	next int
}

// newBoardsSlots draws a side's permanent blocks. With a seed (see
// newBoardsLook) they are the same at every start, so a VPN switched on again
// goes on writing into the blocks it left on the board; with new ones every
// time a phone left 8 blocks, ~180 KB, at each start, and whoever joins the
// board is sent all of it. Two devices of one key share a set: the exit serves
// one of them at a time. Without a seed the blocks are new at every start.
func newBoardsSlots(seed, hash string, exit bool, round int) boardsSlotSet {
	if seed == "" {
		seed = randomHex(32)
	}
	s := boardsSlotSet{seed: seed, hash: hash, exit: exit, round: round}
	draw := func(what string) []byte {
		mac := hmac.New(sha256.New, []byte(seed))
		fmt.Fprintf(mac, "board %s, exit %v, blocks %d, %s", hash, exit, round, what)
		return mac.Sum(nil)
	}
	for i := 0; i < boardsSlots; i++ {
		s.ids = append(s.ids, hex.EncodeToString(draw(fmt.Sprintf("id %d", i))[:16]))
	}
	place := draw("place")
	s.x = 200 + int(binary.BigEndian.Uint32(place)%1200)
	s.y = 200 + int(binary.BigEndian.Uint32(place[4:])%800)
	return s
}

// another is the set a side takes after giving this one up.
func (s boardsSlotSet) another() boardsSlotSet {
	return newBoardsSlots(s.seed, s.hash, s.exit, s.round+1)
}

// has tells whether an object is one of the set's blocks.
func (s boardsSlotSet) has(id string) bool { return slices.Contains(s.ids, id) }

// GuestName is the name the carrier joins the board under.
func (t *BoardsTransport) GuestName() string { return t.look.name }

// asciiJSON is v in JSON with every character beyond ASCII escaped. An API
// call carries its content as JSON in base64, and whatever the server makes of
// the bytes there, a name in Cyrillic comes out of these as it went in.
func asciiJSON(v interface{}) []byte {
	raw, _ := json.Marshal(v)
	out := make([]byte, 0, len(raw))
	for _, r := range string(raw) {
		switch {
		case r < 0x80:
			out = append(out, byte(r))
		case r > 0xffff:
			hi, lo := utf16.EncodeRune(r)
			out = fmt.Appendf(out, `\u%04x\u%04x`, hi, lo)
		default:
			out = fmt.Appendf(out, `\u%04x`, r)
		}
	}
	return out
}
