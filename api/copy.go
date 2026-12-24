package api

// CopyType is the content type of the answer of POST /v1/vcs/copy: frames of a history pack, with a chain frame first
// and a window frame, which holds a CopyWindow, at the end of each window.
const CopyType = "application/vnd.motte.copy"

const FrameCopyChain byte = 7

// CopyRequest asks for the commit, or the tag of a commit, Want and all that it reaches, less what Have reaches.
type CopyRequest struct {
	Want string   `json:"want"`
	Have []string `json:"have,omitempty"`
}

// CopyChain names commits on the first-parent chain of the wanted commit that Have does not reach, newest first.
type CopyChain struct {
	Commits []string `json:"commits"`
}

// CopyLarge names the blobs of a window that no pack holds because of their size.
type CopyLarge struct {
	Blobs []string `json:"blobs"`
}

type CopyWindow struct {
	Commits int `json:"commits"`
	// Complete is false on the last window of an answer that ends early. The client asks again with what it holds.
	Complete bool `json:"complete"`
}
